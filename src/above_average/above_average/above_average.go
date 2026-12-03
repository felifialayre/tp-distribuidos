package above_average

import (
	"errors"
	"fmt"
	"log/slog"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/closed"
	"tp-distribuidos/common/codec"
	"tp-distribuidos/common/dedup"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/persistence"
	"tp-distribuidos/common/protocol/inner"
)

// cuantos articulos van como maximo en un mensaje de resultado hacia el gateway
const maxArticlesPerMessage = 1000

type AboveAverageConfig struct {
	// articulos de 2021 en adelante que llegan de stopwords y promedio que llega del join average,
	// en los dos su key es AboveAveragePrefix + AboveAverageID
	InputStopwordsExchange string
	InputAverageExchange   string
	AboveAveragePrefix     string
	AboveAverageID         int

	// cuantas replicas de stopwords mandan articulos, cada una manda EOF
	StopwordsAmount int

	// resultado de Q5, directo al gateway
	OutputGatewayExchange string

	MomHost string
	MomPort int

	WalPath string
}

type clientState struct {
	articles  []inner.Q5Article
	average   *inner.Average // nil hasta que llega del join average
	stopwords *barrier.Barrier
	processed *dedup.Set // los articulos ya guardados.
}

type AboveAverageFilter struct {
	mom                   middleware.MultiRabbitMiddleware
	aboveAverageID        int // con el que firma los EndOfResults que emite
	stopwordsAmount       int
	outputGatewayExchange string
	clients               map[string]*clientState
	closed                *closed.Set // clientes que ya mandaron su resultado: lo que llegue de ellos se descarta
	wal                   *persistence.WAL
	err                   error
}

// un mensaje a mandar al gateway
type output struct {
	gatewayID string
	body      []byte
}

func NewAboveAverageFilter(config AboveAverageConfig) (*AboveAverageFilter, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	f := &AboveAverageFilter{
		aboveAverageID:        config.AboveAverageID,
		stopwordsAmount:       config.StopwordsAmount,
		outputGatewayExchange: config.OutputGatewayExchange,
		clients:               make(map[string]*clientState),
		closed:                closed.New(),
	}
	// en el restore se aplica al estado y la salida se tira: ya se publico antes de loggear
	wal, err := persistence.OpenAndRestore(config.WalPath, func(data []byte) error {
		_, err := f.apply(data)
		return err
	}, &persistence.Snapshots{Encode: f.encodeState, Load: f.loadState})
	if err != nil {
		return nil, err
	}
	f.wal = wal
	mom, err := f.setUpRabbitCommunication(config)
	if err != nil {
		wal.Close()
		return nil, err
	}
	f.mom = mom
	return f, nil
}

func validateConfig(config AboveAverageConfig) error {
	if config.StopwordsAmount < 1 {
		return errors.New("above average filter needs STOPWORDS_AMOUNT")
	}
	if config.OutputGatewayExchange == "" {
		return errors.New("above average filter needs OUTPUT_GATEWAY_EXCHANGE")
	}
	if config.WalPath == "" {
		return errors.New("above average filter needs WAL_PATH")
	}
	return nil
}

func (f *AboveAverageFilter) setUpRabbitCommunication(config AboveAverageConfig) (middleware.MultiRabbitMiddleware, error) {
	mom, err := middleware.CreateMultiRabbitMiddleware(middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
	})
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s_%d", config.AboveAveragePrefix, config.AboveAverageID)
	if err := mom.AddInputExchange(config.InputStopwordsExchange, middleware.Direct, []string{key}, f.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddInputExchange(config.InputAverageExchange, middleware.Direct, []string{key}, f.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(config.OutputGatewayExchange, middleware.Direct, nil); err != nil {
		mom.Close()
		return nil, err
	}
	return mom, nil
}

func (f *AboveAverageFilter) Run() error {
	defer f.wal.Close()
	defer f.mom.Close()
	if err := f.mom.StartConsuming(); err != nil {
		return err
	}
	return f.err
}

func (f *AboveAverageFilter) Shutdown() {
	_ = f.mom.StopConsuming()
}

// por mensaje: aplicar -> publicar el resultado y el EOF (si con este ya estan los EOF de todos los stopwords y el promedio) -> append -> fsync -> ack
func (f *AboveAverageFilter) callback(msg middleware.Message, ack func(), nack func()) {
	if f.err != nil {
		return // ya fallo: no se ackea, al cerrar la conexion rabbit lo reentrega
	}
	data := []byte(msg.Body)
	outputs, err := f.apply(data)
	if err != nil {
		slog.Error(logmsg.HandlingMessage, "err", err)
		nack()
		return
	}
	for _, out := range outputs {
		if err := f.send(out.gatewayID, out.body); err != nil {
			f.fail(err)
			return
		}
	}
	if err := f.wal.Append(data); err != nil {
		f.fail(err)
		return
	}
	if err := f.wal.Sync(); err != nil {
		f.fail(err)
		return
	}
	ack()
}

// fail deja de consumir sin ackear: el nodo muere, el monitor lo levanta y con el Restore sigue
func (f *AboveAverageFilter) fail(err error) {
	slog.Error("Stopping above average filter", "err", err)
	f.err = err
	_ = f.mom.StopConsuming()
}

// handleArticle guarda el articulo en el estado de su cliente, salvo que el cliente ya haya cerrado
// o que el articulo ya se haya procesado (mismo Seq).
func (f *AboveAverageFilter) handleArticle(a inner.ClientQ5Article) {
	if f.closed.Has(a.Header.ClientID) {
		slog.Warn(logmsg.DiscardedClientClosed, "client", a.Header.ClientID, "type", "q5Article", "url", a.Article.URL)
		return
	}
	state := f.client(a.Header.ClientID)
	if state.processed.Seen(a.Header.Seq) {
		slog.Info("Duplicate article discarded", "client", a.Header.ClientID, "seq", a.Header.Seq, "url", a.Article.URL)
		return
	}
	state.articles = append(state.articles, a.Article)
	state.processed.Mark(a.Header.Seq)
}

// apply aplica el mensaje al estado en memoria y devuelve lo que hay que mandar, nunca manda: lo usa tambien el Restore
func (f *AboveAverageFilter) apply(data []byte) ([]output, error) {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return nil, err
	}

	switch op {
	case inner.OpQ5Articles:
		batch, err := inner.DecodeQ5Articles(data)
		if err != nil {
			return nil, err
		}
		// viene un batch de articulos, pueden ser de distintos clientes
		for _, a := range batch {
			f.handleArticle(a)
		}
		return nil, nil
	case inner.OpEndOfRecords:
		header, sender, err := inner.DecodeEndOfRecords(data)
		if err != nil {
			return nil, err
		}
		if f.closed.Has(header.ClientID) {
			return nil, nil // el cliente ya cerro, mensaje repetido/diferido
		}
		state := f.client(header.ClientID)
		state.stopwords.Add(sender)
		return f.tryFilter(header), nil
	case inner.OpAverage:
		header, average, err := inner.DecodeAverage(data)
		if err != nil {
			return nil, err
		}
		if f.closed.Has(header.ClientID) {
			return nil, nil // el cliente ya cerro, promedio repetido o tardio
		}
		state := f.client(header.ClientID)
		state.average = &average // asignar el mismo promedio dos veces no cambia nada
		return f.tryFilter(header), nil
	case inner.OpClientDisconnect:
		header, err := inner.DecodeClientDisconnect(data)
		if err != nil {
			return nil, err
		}
		f.handleClientDisconnect(header)
		return nil, nil
	default:
		return nil, inner.ErrUnexpectedOpcode
	}
}

// filtra recien cuando tiene los articulos de todas las replicas de stopwords y el promedio,
// lleguen en el orden que lleguen. Devuelve el resultado en chunks y el EOF para el gateway
func (f *AboveAverageFilter) tryFilter(header inner.Header) []output {
	state := f.client(header.ClientID)
	if !state.stopwords.Complete() || state.average == nil {
		return nil
	}
	if !state.stopwords.TryFinish() {
		return nil
	}

	var above []inner.Q5Article
	for _, article := range state.articles {
		if float64(article.Count) > state.average.Value {
			above = append(above, article)
		}
	}
	slog.Info("Q5 filtered", "client", header.ClientID, "articles", len(state.articles), "above", len(above))
	// ya no llega nada mas de este cliente (salvo repetidos): se borra su estado y queda la lapida
	delete(f.clients, header.ClientID)
	f.closed.Add(header.ClientID)

	var outputs []output
	for index := 0; len(above) > 0; index++ {
		chunk := above[:min(len(above), maxArticlesPerMessage)]
		above = above[len(chunk):]
		outputs = append(outputs, output{gatewayID: header.GatewayID, body: inner.EncodeQ5Result(header, chunk, f.aboveAverageID, index)})
	}
	return append(outputs, output{gatewayID: header.GatewayID, body: inner.EncodeEndOfResults(header, inner.Q5, f.aboveAverageID)})
}

// handleClientDisconnect borra el estado del cliente que se desconecto sin terminar de mandar sus filas
func (f *AboveAverageFilter) handleClientDisconnect(header inner.Header) {
	if f.closed.Has(header.ClientID) {
		return // el cliente ya cerro, disconnect repetido o tardio
	}
	_, hadState := f.clients[header.ClientID]
	slog.Info(logmsg.ClientDisconnected, "client", header.ClientID, "had_state", hadState)
	delete(f.clients, header.ClientID)
	f.closed.Add(header.ClientID)
}

func (f *AboveAverageFilter) client(clientID string) *clientState {
	state, ok := f.clients[clientID]
	if !ok {
		state = &clientState{stopwords: barrier.New(f.stopwordsAmount), processed: dedup.New()}
		f.clients[clientID] = state
	}
	return state
}

func (f *AboveAverageFilter) send(gatewayID string, body []byte) error {
	return f.mom.Publish(f.outputGatewayExchange, []string{gatewayID}, middleware.Message{Body: string(body)})
}

// encodeState escribe el estado de los clientes abiertos y los cerrados para el snapshot del wal.
// average es nil hasta que llega el promedio, por eso va un bool antes
func (f *AboveAverageFilter) encodeState() []byte {
	var w codec.Writer
	w.Uint32(uint32(len(f.clients)))
	for clientID, state := range f.clients {
		w.String(clientID)
		state.stopwords.EncodeTo(&w)
		w.Uint32(uint32(len(state.articles)))
		for _, article := range state.articles {
			w.String(article.URL)
			w.Uint32(article.Count)
		}
		w.Bool(state.average != nil)
		if state.average != nil {
			w.Float64(state.average.Value)
		}
		state.processed.EncodeTo(&w)
	}
	f.closed.Prune()
	f.closed.EncodeTo(&w)
	return w.Bytes()
}

// loadState reemplaza el estado por el de un snapshot escrito con encodeState
func (f *AboveAverageFilter) loadState(data []byte) error {
	r := codec.NewReader(data)
	clients := make(map[string]*clientState)
	for range r.Len() {
		clientID := r.String()
		state := &clientState{stopwords: barrier.Decode(r)}
		if n := r.Len(); n > 0 {
			state.articles = make([]inner.Q5Article, n)
			for i := range state.articles {
				state.articles[i].URL = r.String()
				state.articles[i].Count = r.Uint32()
			}
		}
		if r.Bool() {
			state.average = &inner.Average{Value: r.Float64()}
		}
		state.processed = dedup.Decode(r)
		clients[clientID] = state
	}
	closedClients := closed.Decode(r)
	if err := r.Err(); err != nil {
		return err
	}
	f.clients = clients
	f.closed = closedClients
	return nil
}
