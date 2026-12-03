package reducer

import (
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/closed"
	"tp-distribuidos/common/codec"
	"tp-distribuidos/common/dedup"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/persistence"
	"tp-distribuidos/common/protocol/inner"
	"tp-distribuidos/common/ranking"
)

type ReducerConfig struct {
	// conteos que llegan de los accumulators, su key es ReducerPrefix + ReducerID
	InputAccumulatorExchange string
	ReducerPrefix            string
	ReducerID                int

	// cuantos accumulators (replicas) mandan conteos, cada uno manda su propio EndOfRecords
	AccumulatorAmount int

	// top parcial al sorter, keys: SorterPrefix + ID (recorriendo SorterAmount)
	OutputSorterExchange string
	SorterPrefix         string
	SorterAmount         int

	MomHost string
	MomPort int

	WalPath string
}

type clientState struct {
	counts       map[string]uint32
	accumulators *barrier.Barrier
	processed    map[int]*dedup.Set
}

type Reducer struct {
	mom               middleware.MultiRabbitMiddleware
	reducerID         int
	accumulatorAmount int
	outputExchange    string
	sorterKeys        []string
	clients           map[string]*clientState
	closed            *closed.Set // clientes que ya mandaron su top parcial: lo que llegue de ellos se descarta
	wal               *persistence.WAL
	err               error
}

// un mensaje a mandar al sorter
type output struct {
	key  []string
	body []byte
}

func NewReducer(config ReducerConfig) (*Reducer, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	r := &Reducer{
		reducerID:         config.ReducerID,
		accumulatorAmount: config.AccumulatorAmount,
		outputExchange:    config.OutputSorterExchange,
		sorterKeys:        keys(config.SorterPrefix, config.SorterAmount),
		clients:           make(map[string]*clientState),
		closed:            closed.New(),
	}
	// en el restore se aplica al estado y la salida se tira: ya se publico antes de loggear
	wal, err := persistence.OpenAndRestore(config.WalPath, func(data []byte) error {
		_, err := r.apply(data)
		return err
	}, &persistence.Snapshots{Encode: r.encodeState, Load: r.loadState})
	if err != nil {
		return nil, err
	}
	r.wal = wal
	mom, err := r.setUpRabbitCommunication(config)
	if err != nil {
		wal.Close()
		return nil, err
	}
	r.mom = mom
	return r, nil
}

func validateConfig(config ReducerConfig) error {
	if config.AccumulatorAmount < 1 {
		return errors.New("reducer needs ACCUMULATOR_AMOUNT")
	}
	if config.WalPath == "" {
		return errors.New("reducer needs WAL_PATH")
	}
	if config.OutputSorterExchange == "" || config.SorterPrefix == "" || config.SorterAmount < 1 {
		return errors.New("reducer needs OUTPUT_SORTER_EXCHANGE, SORTER_PREFIX and SORTER_AMOUNT")
	}
	return nil
}

func (r *Reducer) setUpRabbitCommunication(config ReducerConfig) (middleware.MultiRabbitMiddleware, error) {
	mom, err := middleware.CreateMultiRabbitMiddleware(middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
	})
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s_%d", config.ReducerPrefix, config.ReducerID)
	if err := mom.AddInputExchange(config.InputAccumulatorExchange, middleware.Direct, []string{key}, r.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(r.outputExchange, middleware.Direct, r.sorterKeys); err != nil {
		mom.Close()
		return nil, err
	}
	return mom, nil
}

func keys(prefix string, amount int) []string {
	listOfKeys := make([]string, 0, amount)
	for i := range amount {
		listOfKeys = append(listOfKeys, fmt.Sprintf("%s_%d", prefix, i))
	}
	return listOfKeys
}

func (r *Reducer) Run() error {
	defer r.wal.Close()
	defer r.mom.Close()
	if err := r.mom.StartConsuming(); err != nil {
		return err
	}
	return r.err
}

func (r *Reducer) Shutdown() {
	_ = r.mom.StopConsuming()
}

// por mensaje: aplicar -> publicar el top y el EOF (si con este llegaron los EOF de todos los accumulators) -> append -> fsync -> ack
func (r *Reducer) callback(msg middleware.Message, ack func(), nack func()) {
	if r.err != nil {
		return // ya fallo: no se ackea, al cerrar la conexion rabbit lo reentrega
	}
	data := []byte(msg.Body)
	outputs, err := r.apply(data)
	if err != nil {
		slog.Error(logmsg.HandlingMessage, "err", err)
		nack()
		return
	}
	for _, out := range outputs {
		if err := r.mom.Publish(r.outputExchange, out.key, middleware.Message{Body: string(out.body)}); err != nil {
			r.fail(err)
			return
		}
	}
	if err := r.wal.Append(data); err != nil {
		r.fail(err)
		return
	}
	if err := r.wal.Sync(); err != nil {
		r.fail(err)
		return
	}
	ack()
}

// fail deja de consumir sin ackear: el nodo muere, el monitor lo levanta y con el Restore sigue
func (r *Reducer) fail(err error) {
	slog.Error("Stopping reducer", "err", err)
	r.err = err
	_ = r.mom.StopConsuming()
}

// apply aplica el mensaje al estado en memoria y devuelve lo que hay que mandar, nunca manda: lo usa tambien el Restore
func (r *Reducer) apply(data []byte) ([]output, error) {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return nil, err
	}

	switch op {
	case inner.OpWordCounts:
		header, counts, sender, chunk, err := inner.DecodeWordCounts(data)
		if err != nil {
			return nil, err
		}
		r.handleWordCounts(header, counts, sender, chunk)
		return nil, nil
	case inner.OpEndOfRecords:
		header, sender, err := inner.DecodeEndOfRecords(data)
		if err != nil {
			return nil, err
		}
		return r.handleEndOfRecords(header, sender), nil
	case inner.OpClientDisconnect:
		header, err := inner.DecodeClientDisconnect(data)
		if err != nil {
			return nil, err
		}
		return r.handleClientDisconnect(header), nil
	default:
		return nil, inner.ErrUnexpectedOpcode
	}
}

func (r *Reducer) handleWordCounts(header inner.Header, counts []inner.WordCount, sender, chunk int) {
	if r.closed.Has(header.ClientID) {
		slog.Warn(logmsg.DiscardedClientClosed, "client", header.ClientID, "type", "wordCounts", "counts", len(counts))
		return // el cliente ya cerro, conteos repetidos de un accumulator que se cayo y volvio
	}
	state := r.client(header.ClientID)
	processed := chunksProcessed(state, sender)
	if processed.Seen(uint64(chunk)) {
		slog.Info("Duplicate chunk discarded", "client", header.ClientID, "accumulator", sender, "chunk", chunk, "counts", len(counts))
		return
	}
	for _, wc := range counts {
		state.counts[wc.Word] += wc.Count
	}
	processed.Mark(uint64(chunk))
}

// chunksProcessed devuelve los chunks ya sumados de ese accumulator, si no existe lo crea
func chunksProcessed(state *clientState, sender int) *dedup.Set {
	processed, ok := state.processed[sender]
	if !ok {
		processed = dedup.New()
		state.processed[sender] = processed
	}
	return processed
}

// handleEndOfRecords devuelve el top parcial y el EOF para el sorter si con este EOF se completo el cliente
func (r *Reducer) handleEndOfRecords(header inner.Header, sender int) []output {
	if r.closed.Has(header.ClientID) {
		return nil // el cliente ya cerro, EOF repetido o tardio
	}
	state := r.client(header.ClientID)
	state.accumulators.Add(sender)
	if !state.accumulators.TryFinish() {
		return nil
	}

	top := ranking.NewTopN(ranking.TopSize)
	for word, count := range state.counts {
		top.Add(inner.WordCount{Word: word, Count: count})
	}
	slog.Info("Partial top ready", "client", header.ClientID, "words", len(state.counts))
	// ya no llega nada mas de este cliente (salvo repetidos): se borra su estado y queda la lapida
	delete(r.clients, header.ClientID)
	r.closed.Add(header.ClientID)

	key := []string{r.sorterKeys[crc32.ChecksumIEEE([]byte(header.ClientID))%uint32(len(r.sorterKeys))]}
	var outputs []output
	if items := top.Items(); len(items) > 0 {
		outputs = append(outputs, output{key: key, body: inner.EncodeWordCounts(header, items, r.reducerID, 0)})
	}
	return append(outputs, output{key: key, body: inner.EncodeEndOfRecords(header, r.reducerID)})
}

func (r *Reducer) handleClientDisconnect(header inner.Header) []output {
	if r.closed.Has(header.ClientID) {
		return nil // el cliente ya cerro, disconnect repetido o tardio
	}
	state, hadState := r.clients[header.ClientID]
	words := 0
	if hadState {
		words = len(state.counts)
	}
	slog.Info(logmsg.ClientDisconnected, "client", header.ClientID, "had_state", hadState, "words", words)
	delete(r.clients, header.ClientID)
	r.closed.Add(header.ClientID)

	// todos los conteos de un cliente van al mismo sorter, el disconnect tambien
	key := []string{r.sorterKeys[crc32.ChecksumIEEE([]byte(header.ClientID))%uint32(len(r.sorterKeys))]}
	return []output{{key: key, body: inner.EncodeClientDisconnect(header)}}
}

func (r *Reducer) client(clientID string) *clientState {
	state, ok := r.clients[clientID]
	if !ok {
		state = &clientState{counts: make(map[string]uint32), accumulators: barrier.New(r.accumulatorAmount), processed: make(map[int]*dedup.Set)}
		r.clients[clientID] = state
	}
	return state
}

// encodeState escribe el estado de los clientes abiertos y los cerrados para el snapshot del wal
func (r *Reducer) encodeState() []byte {
	var w codec.Writer
	w.Uint32(uint32(len(r.clients)))
	for clientID, state := range r.clients {
		w.String(clientID)
		state.accumulators.EncodeTo(&w)
		w.Uint32(uint32(len(state.counts)))
		for word, count := range state.counts {
			w.String(word)
			w.Uint32(count)
		}
		// un set de chunks por accumulator
		w.Uint32(uint32(len(state.processed)))
		for sender, chunks := range state.processed {
			w.Int(sender)
			chunks.EncodeTo(&w)
		}
	}
	r.closed.Prune()
	r.closed.EncodeTo(&w)
	return w.Bytes()
}

// loadState reemplaza el estado por el de un snapshot escrito con encodeState
func (r *Reducer) loadState(data []byte) error {
	reader := codec.NewReader(data)
	clients := make(map[string]*clientState)
	for range reader.Len() {
		clientID := reader.String()
		state := &clientState{accumulators: barrier.Decode(reader), counts: make(map[string]uint32), processed: make(map[int]*dedup.Set)}
		for range reader.Len() {
			word := reader.String()
			state.counts[word] = reader.Uint32()
		}
		for range reader.Len() {
			sender := reader.Int()
			state.processed[sender] = dedup.Decode(reader)
		}
		clients[clientID] = state
	}
	closedClients := closed.Decode(reader)
	if err := reader.Err(); err != nil {
		return err
	}
	r.clients = clients
	r.closed = closedClients
	return nil
}
