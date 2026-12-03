package image_downloader

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/closed"
	"tp-distribuidos/common/codec"
	"tp-distribuidos/common/dedup"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/persistence"
	"tp-distribuidos/common/protocol/inner"
)

type ImageDownloaderConfig struct {
	// info del nodo + input
	InputFilterExchange string
	IDownloaderPrefix   string
	IDownloaderID       int

	// cuantas replicas de filter mandan biografias: cada una manda su propio EOF
	FilterAmount int

	// cantidad de goroutines que bajan imágenes en paralelo
	Workers int

	// resultado de Q2, directo al gateway
	OutputGatewayExchange string

	MomHost string
	MomPort int

	// data y metadata para el uso de wikimedia
	UserAgent          string
	HTTPTimeoutSeconds int
	MaxRetries         int
	MaxDownloadMbps    int // limite de velocidad entre todos los workers

	WalPath string
}

// tipos de entrada del wal: un byte con el tipo y despues el mensaje inner crudo. Hace falta el tipo
// porque entryReceived y entryDone son el mismo mensaje (la biografia)
const (
	entryReceived   byte = iota // llego una biografia
	entryDone                   // se publico la biografia. si era la ultima, tambien el EndOfResults
	entryEOF                    // llego el EOF de un filter. si completo, ya se mando el EndOfResults
	entryDisconnect             // el cliente se desconecto sin terminar: se borra su estado
)

// job es una tarea (descarga de imágen) pendiente,
// viene con el ack para que cada subrutina lo llame al terminar
type job struct {
	header    inner.Header
	biography inner.Biography
	data      []byte // el mensaje crudo, para loggearlo como terminado
	ack       func()
}

// clientState sirve para la barrera por cliente, con concurrencia en descargas
// por más que hayan llegado todos los EOFs pueden haber descargas en curso.
// pending y done van al wal: despues de una caida se sabe exactamente que biografias faltan
// (las va a reentregar rabbit porque no se ackearon) y no se cierra el cliente antes de tiempo
type clientState struct {
	header  inner.Header
	pending map[uint64]bioState // biografias recibidas sin terminar, por seq
	done    *dedup.Set          // biografias ya publicadas, para descartar las repetidas
	filters *barrier.Barrier
}

// estado de una biografia recibida que todavia no termino
type bioState int

const (
	waiting     bioState = iota // en el wal pero sin worker: espera la reentrega despues de una caida
	downloading                 // la tiene un worker
)

type ImageDownloader struct {
	mom                   middleware.MultiRabbitMiddleware
	fetcher               *Fetcher
	idownloaderID         int
	filterAmount          int
	workers               int
	outputGatewayExchange string

	jobs chan job       // el dispatcher encola, los workers consumen
	wg   sync.WaitGroup // espera a los workers en el shutdown

	mutex   sync.Mutex // protege clients, wal y err. el wal se escribe en el mismo orden en que cambia el estado
	clients map[string]*clientState
	closed  *closed.Set // clientes que ya mandaron su EndOfResults: lo que llegue de ellos se descarta
	wal     *persistence.WAL
	err     error
}

func NewImageDownloader(config ImageDownloaderConfig) (*ImageDownloader, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	downloader := &ImageDownloader{
		fetcher:               NewFetcher(config.UserAgent, time.Duration(config.HTTPTimeoutSeconds)*time.Second, config.MaxRetries, config.MaxDownloadMbps),
		idownloaderID:         config.IDownloaderID,
		filterAmount:          config.FilterAmount,
		workers:               config.Workers,
		outputGatewayExchange: config.OutputGatewayExchange,
		jobs:                  make(chan job),
		clients:               make(map[string]*clientState),
		closed:                closed.New(),
	}
	// en el restore se aplica al estado y la salida se tira: ya se publico antes de loggear
	wal, err := persistence.OpenAndRestore(config.WalPath, func(data []byte) error {
		_, err := downloader.apply(data)
		return err
	}, &persistence.Snapshots{Encode: downloader.encodeState, Load: downloader.loadState})
	if err != nil {
		return nil, err
	}
	downloader.wal = wal
	mom, err := downloader.setUpRabbitCommunication(config)
	if err != nil {
		wal.Close()
		return nil, err
	}
	downloader.mom = mom
	return downloader, nil
}

func validateConfig(config ImageDownloaderConfig) error {
	if config.FilterAmount < 1 {
		return errors.New("image downloader needs FILTER_AMOUNT")
	}
	if config.OutputGatewayExchange == "" {
		return errors.New("image downloader needs OUTPUT_GATEWAY_EXCHANGE")
	}
	if config.Workers < 1 {
		return errors.New("image downloader needs IDOWNLOADER_WORKERS >= 1")
	}
	if config.WalPath == "" {
		return errors.New("image downloader needs WAL_PATH")
	}
	return nil
}

func (downloader *ImageDownloader) setUpRabbitCommunication(config ImageDownloaderConfig) (middleware.MultiRabbitMiddleware, error) {
	mom, err := middleware.CreateMultiRabbitMiddleware(middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
		// con W workers queremos W descargas en al mismo tiempo y una extra para el EOF
		Prefetch: config.Workers + 4,
	})
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s_%d", config.IDownloaderPrefix, config.IDownloaderID)
	if err := mom.AddInputExchange(config.InputFilterExchange, middleware.Direct, []string{key}, downloader.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(config.OutputGatewayExchange, middleware.Direct, nil); err != nil {
		mom.Close()
		return nil, err
	}
	return mom, nil
}

func (downloader *ImageDownloader) Run() error {
	defer downloader.wal.Close()
	defer downloader.mom.Close()
	downloader.startWorkers()
	err := downloader.mom.StartConsuming()
	close(downloader.jobs)
	downloader.wg.Wait() // espera las descargas en curso antes de cortar
	if err != nil {
		return err
	}
	downloader.mutex.Lock()
	defer downloader.mutex.Unlock()
	return downloader.err
}

func (downloader *ImageDownloader) Shutdown() {
	_ = downloader.mom.StopConsuming()
}

func (downloader *ImageDownloader) startWorkers() {
	downloader.wg.Add(downloader.workers)
	for range downloader.workers {
		go downloader.worker()
	}
}

func (downloader *ImageDownloader) worker() {
	defer downloader.wg.Done()
	for j := range downloader.jobs {
		downloader.process(j)
	}
}

// callback corre en un thread: procesa secuencialmente los mensajes recibidos
// encolando las tareas para los workers, obviamente también es el que procesa los EOFs
func (downloader *ImageDownloader) callback(msg middleware.Message, ack func(), nack func()) {
	if downloader.failed() {
		return // ya fallo: no se ackea, al cerrar la conexion rabbit lo reentrega
	}
	data := []byte(msg.Body)
	op, err := inner.ReadOpcode(data)
	if err != nil {
		slog.Error("Reading opcode", "err", err)
		nack()
		return
	}

	switch op {
	case inner.OpBiography:
		header, biography, err := inner.DecodeBiography(data)
		if err != nil {
			slog.Error("Decoding biography", "err", err)
			nack()
			return
		}
		downloader.onBiography(header, biography, data, ack) // el ack lo hace el worker
	case inner.OpEndOfRecords:
		if _, _, err := inner.DecodeEndOfRecords(data); err != nil {
			slog.Error("Decoding EOF", "err", err)
			nack()
			return
		}
		downloader.onEndOfRecords(data, ack)
	case inner.OpClientDisconnect:
		if _, err := inner.DecodeClientDisconnect(data); err != nil {
			slog.Error("Decoding disconnect", "err", err)
			nack()
			return
		}
		downloader.onClientDisconnect(data, ack)
	default:
		slog.Error("Unexpected opcode", "op", op)
		nack()
	}
}

// onBiography loggea la biografia como recibida y la manda a un worker. Esta en disco antes de
// procesar el siguiente mensaje, asi un EOF que viene atras nunca se loggea sin ella
func (downloader *ImageDownloader) onBiography(header inner.Header, biography inner.Biography, data []byte, ack func()) {
	downloader.mutex.Lock()
	if downloader.closed.Has(header.ClientID) {
		downloader.mutex.Unlock()
		slog.Warn(logmsg.DiscardedClientClosed, "client", header.ClientID, "type", "biography", "seq", header.Seq, "url", biography.URL)
		ack() // el cliente ya cerro, biografia repetida de un filter que se cayo y volvio
		return
	}
	state := downloader.clientLocked(header)
	st, isPending := state.pending[header.Seq] //devuelve el valor y si la clave existe (si no existe st es waiting por default)
	if state.done.Seen(header.Seq) || st == downloading {
		downloader.mutex.Unlock()
		slog.Warn("Duplicate biography discarded", "client", header.ClientID, "seq", header.Seq, "url", biography.URL)
		ack() // ya se proceso o la tiene un worker: repetida de un filter que se cayo y volvio
		return
	}
	if !isPending {
		// nueva. si ya estaba pendiente es la reentrega de una que se loggeo antes de la caida
		if err := downloader.handleLocked(entryReceived, data); err != nil {
			downloader.mutex.Unlock()
			downloader.fail(err)
			return
		}
	}
	state.pending[header.Seq] = downloading
	downloader.mutex.Unlock()
	downloader.jobs <- job{header: header, biography: biography, data: data, ack: ack}
}

// process baja la imagen (sin lock) y publica. después actualiza la barrera.
// Si el cliente se desconecto mientras la biografia esperaba en la cola de los workers no se baja
func (downloader *ImageDownloader) process(j job) {
	if downloader.clientClosed(j.header.ClientID) {
		slog.Warn("Biography discarded, client already closed", "client", j.header.ClientID, "seq", j.header.Seq, "url", j.biography.URL)
		j.ack()
		return
	}
	if err := downloader.publishBiography(j.header, j.biography); err != nil {
		downloader.fail(err)
		return
	}
	downloader.onBiographyDone(j)
}

// publishBiography baja la imagen (si hay) y publica el Q2Result. Si el artículo
// no tiene imagen, o si la descarga falla, se publica igual con bytes vacios.
func (downloader *ImageDownloader) publishBiography(header inner.Header, biography inner.Biography) error {
	if biography.ImageURL == "" {
		slog.Info("Biography without image", "client", header.ClientID, "name", biography.Name)
		return downloader.publishResult(header, biography, nil)
	}
	imgBytes, err := downloader.fetcher.FetchImage(biography.ImageURL)
	if err != nil {
		slog.Warn("Could not download image, publishing without it", "client", header.ClientID, "url", biography.ImageURL, "err", err)
		return downloader.publishResult(header, biography, nil)
	}
	slog.Info("Image downloaded", "client", header.ClientID, "name", biography.Name, "bytes", len(imgBytes))
	return downloader.publishResult(header, biography, imgBytes)
}

func (downloader *ImageDownloader) publishResult(header inner.Header, biography inner.Biography, imgBytes []byte) error {
	result := inner.Q2Result{Name: biography.Name, URL: biography.URL, ImageBytes: imgBytes}
	body := inner.EncodeQ2Result(header, result)
	return downloader.mom.Publish(downloader.outputGatewayExchange, []string{header.GatewayID}, middleware.Message{Body: string(body)})
}

// onBiographyDone loggea la biografia como terminada (si era la ultima del cliente, antes manda
// el EndOfResults) y recien ahi la ackea
func (downloader *ImageDownloader) onBiographyDone(j job) {
	downloader.mutex.Lock()
	if downloader.err != nil {
		downloader.mutex.Unlock()
		return
	}
	if downloader.closed.Has(j.header.ClientID) {
		downloader.mutex.Unlock()
		slog.Warn("Biography discarded, client already closed", "client", j.header.ClientID, "seq", j.header.Seq, "url", j.biography.URL)
		j.ack() // se desconecto mientras se bajaba la imagen -> no se loggea, su estado ya no existe
		return
	}
	err := downloader.handleLocked(entryDone, j.data)
	downloader.mutex.Unlock()
	if err != nil {
		downloader.fail(err)
		return
	}
	j.ack()
}

// onEndOfRecords loggea el EOF de un filter (si completo el cliente, antes manda el EndOfResults)
// y lo ackea. Si quedan descargas el cierre lo hace la ultima en onBiographyDone
func (downloader *ImageDownloader) onEndOfRecords(data []byte, ack func()) {
	downloader.mutex.Lock()
	err := downloader.handleLocked(entryEOF, data)
	downloader.mutex.Unlock()
	if err != nil {
		downloader.fail(err)
		return
	}
	ack()
}

func (downloader *ImageDownloader) onClientDisconnect(data []byte, ack func()) {
	downloader.mutex.Lock()
	err := downloader.handleLocked(entryDisconnect, data)
	downloader.mutex.Unlock()
	if err != nil {
		downloader.fail(err)
		return
	}
	ack()
}

// handleLocked (con mutex tomado ANTES) es el camino de cada entrada, igual que en los otros nodos:
// aplicar -> publicar el EndOfResults (si cerro el cliente) -> append -> fsync. El que llama ackea.
// Si la entrada que cierra el cliente esta en el wal, el EndOfResults ya salio. El mutex se mantiene
// hasta el fsync asi el wal queda en el mismo orden en que cambio el estado
func (downloader *ImageDownloader) handleLocked(kind byte, data []byte) error {
	entry := append([]byte{kind}, data...)
	finished, err := downloader.apply(entry)
	if err != nil {
		return err
	}
	if finished != nil {
		if err := downloader.sendEndOfResults(*finished); err != nil {
			return err
		}
	}
	if err := downloader.wal.Append(entry); err != nil {
		return err
	}
	return downloader.wal.Sync()
}

func (downloader *ImageDownloader) sendEndOfResults(header inner.Header) error {
	slog.Info("Q2 finished", "client", header.ClientID)
	body := inner.EncodeEndOfResults(header, inner.Q2, downloader.idownloaderID)
	return downloader.mom.Publish(downloader.outputGatewayExchange, []string{header.GatewayID}, middleware.Message{Body: string(body)})
}

// apply aplica una entrada al estado en memoria y devuelve el header del cliente si con esta
// se cerro (llegaron todos los EOF y no quedan descargas), nunca manda: lo usa tambien el Restore
func (downloader *ImageDownloader) apply(entry []byte) (*inner.Header, error) {
	if len(entry) == 0 {
		return nil, errors.New("empty wal entry")
	}
	kind, data := entry[0], entry[1:]
	switch kind {
	case entryReceived:
		header, _, err := inner.DecodeBiography(data)
		if err != nil {
			return nil, err
		}
		if downloader.closed.Has(header.ClientID) {
			return nil, nil // el cliente ya cerro: no se le recrea el estado
		}
		downloader.clientLocked(header).pending[header.Seq] = waiting // en el restore ningun worker la tiene: espera la reentrega
		return nil, nil
	case entryDone:
		header, _, err := inner.DecodeBiography(data)
		if err != nil {
			return nil, err
		}
		if downloader.closed.Has(header.ClientID) {
			return nil, nil // el cliente ya cerro: no se le recrea el estado
		}
		state := downloader.clientLocked(header)
		delete(state.pending, header.Seq)
		state.done.Mark(header.Seq)
		return downloader.tryClose(state), nil
	case entryEOF:
		header, sender, err := inner.DecodeEndOfRecords(data)
		if err != nil {
			return nil, err
		}
		if downloader.closed.Has(header.ClientID) {
			return nil, nil // el cliente ya cerro, EOF repetido o tardio
		}
		state := downloader.clientLocked(header)
		state.filters.Add(sender)
		return downloader.tryClose(state), nil
	case entryDisconnect:
		header, err := inner.DecodeClientDisconnect(data)
		if err != nil {
			return nil, err
		}
		downloader.handleDisconnectLocked(header)
		return nil, nil
	default:
		return nil, fmt.Errorf("unknown wal entry %d", kind)
	}
}

// tryClose devuelve el header del cliente una sola vez: cuando llegaron todos los EOF Y no quedan
// descargas. Se chequea al terminar una biografia y al llegar un EOF porque no sabemos cual pasa ultimo
func (downloader *ImageDownloader) tryClose(state *clientState) *inner.Header {
	if len(state.pending) > 0 || !state.filters.TryFinish() {
		return nil
	}
	// sin pendientes ningun worker tiene biografias de este cliente y no llega nada mas (salvo repetidos):
	// se borra su estado y queda la lapida
	downloader.forgetLocked(state.header.ClientID)
	header := state.header
	return &header
}

// handleDisconnectLocked borra el estado del cliente que se desconecto sin terminar de mandar sus
// filas y deja la lapida.
func (downloader *ImageDownloader) handleDisconnectLocked(header inner.Header) {
	if downloader.closed.Has(header.ClientID) {
		return // el cliente ya cerro, disconnect repetido o tardio
	}
	state, hadState := downloader.clients[header.ClientID]
	pending := 0
	if hadState {
		pending = len(state.pending)
	}
	slog.Info(logmsg.ClientDisconnected, "client", header.ClientID, "had_state", hadState, "pending", pending)
	downloader.forgetLocked(header.ClientID)
}

// forgetLocked borra el estado del cliente y le deja la lapida, necesita el mutex tomado
func (downloader *ImageDownloader) forgetLocked(clientID string) {
	delete(downloader.clients, clientID)
	downloader.closed.Add(clientID)
}

// fail deja de consumir sin ackear: el nodo muere, el monitor lo levanta y con el Restore sigue
func (downloader *ImageDownloader) fail(err error) {
	slog.Error("Stopping image downloader", "err", err)
	downloader.mutex.Lock()
	if downloader.err == nil {
		downloader.err = err
	}
	downloader.mutex.Unlock()
	_ = downloader.mom.StopConsuming()
}

// clientClosed dice si el cliente ya cerro (termino o se desconecto), lo usan los workers
func (downloader *ImageDownloader) clientClosed(clientID string) bool {
	downloader.mutex.Lock()
	defer downloader.mutex.Unlock()
	return downloader.closed.Has(clientID)
}

func (downloader *ImageDownloader) failed() bool {
	downloader.mutex.Lock()
	defer downloader.mutex.Unlock()
	return downloader.err != nil
}

// clientLocked devuelve el estado del cliente (creandolo si no existe), necesita el mutex tomado.
func (downloader *ImageDownloader) clientLocked(header inner.Header) *clientState {
	state, ok := downloader.clients[header.ClientID]
	if !ok {
		state = &clientState{
			header:  header,
			pending: make(map[uint64]bioState),
			done:    dedup.New(),
			filters: barrier.New(downloader.filterAmount),
		}
		downloader.clients[header.ClientID] = state
	}
	return state
}

// encodeState escribe el estado de los clientes abiertos y los cerrados para el snapshot del wal. corre con el mutex
// tomado: el Sync que lo dispara se llama dentro de handleLocked. De pending van solo los seq,
// si una la tenia un worker igual se vuelve a pedir: rabbit la reentrega porque no se ackeo
func (downloader *ImageDownloader) encodeState() []byte {
	var w codec.Writer
	w.Uint32(uint32(len(downloader.clients)))
	for clientID, state := range downloader.clients {
		w.String(clientID)
		w.String(state.header.ClientID)
		w.String(state.header.GatewayID)
		w.Uint64(state.header.Seq)
		w.Uint32(uint32(len(state.pending)))
		for seq := range state.pending {
			w.Uint64(seq)
		}
		state.done.EncodeTo(&w)
		state.filters.EncodeTo(&w)
	}
	downloader.closed.Prune()
	downloader.closed.EncodeTo(&w)
	return w.Bytes()
}

// loadState reemplaza el estado por el de un snapshot escrito con encodeState. las pending quedan
// todas en waiting, igual que en el restore del wal: ningun worker las tiene
func (downloader *ImageDownloader) loadState(data []byte) error {
	r := codec.NewReader(data)
	clients := make(map[string]*clientState)
	for range r.Len() {
		clientID := r.String()
		state := &clientState{}
		state.header.ClientID = r.String()
		state.header.GatewayID = r.String()
		state.header.Seq = r.Uint64()
		n := r.Len()
		state.pending = make(map[uint64]bioState, n)
		for range n {
			state.pending[r.Uint64()] = waiting
		}
		state.done = dedup.Decode(r)
		state.filters = barrier.Decode(r)
		clients[clientID] = state
	}
	closedClients := closed.Decode(r)
	if err := r.Err(); err != nil {
		return err
	}
	downloader.clients = clients
	downloader.closed = closedClients
	return nil
}
