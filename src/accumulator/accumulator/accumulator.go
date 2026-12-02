package accumulator

import (
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"slices"
	"time"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/closed"
	"tp-distribuidos/common/codec"
	"tp-distribuidos/common/dedup"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/parquet_row"
	"tp-distribuidos/common/persistence"
	"tp-distribuidos/common/protocol/inner"
)

// cuantos pares palabra/cantidad van como maximo en un mensaje hacia un reducer
const maxCountsPerMessage = 50000

// Q5: el promedio se calcula con los abstracts anteriores a esta fecha
var cutoff = time.Date(2021, time.January, 1, 0, 0, 0, 0, time.UTC)

type AccumulatorConfig struct {
	// palabras que llegan de stopwords, su key es AccumulatorPrefix + AccumulatorID
	InputStopwordsExchange string
	AccumulatorPrefix      string
	AccumulatorID          int

	// cuantas replicas de stopwords mandan palabras, cada una manda su propio EndOfRecords
	StopwordsAmount int

	// conteos a los reducers, keys: ReducerPrefix + ID (recorriendo ReducerAmount)
	OutputReducerExchange string
	ReducerPrefix         string
	ReducerAmount         int

	// suma parcial para el promedio de Q5, keys: JoinAveragePrefix + ID (elegido por cliente)
	OutputJoinAverageExchange string
	JoinAveragePrefix         string
	JoinAverageAmount         int

	MomHost string
	MomPort int

	WalPath string
}

type clientState struct {
	counts         map[string]uint32    // palabra en cuantos abstracts aparece
	partialAverage inner.PartialAverage // palabras y abstracts anteriores a 2021 (Q5)
	stopwords      *barrier.Barrier     // barrera de cuenta de eofs
	processed      *dedup.Set           // los abstracts ya contados
}

type Accumulator struct {
	mom                 middleware.MultiRabbitMiddleware
	accumulatorID       int // con el que firma el EOF y el parcial que emite
	stopwordsAmount     int
	outputExchange      string
	reducerKeys         []string
	joinAverageExchange string
	joinAverageKeys     []string
	clients             map[string]*clientState
	closed              *closed.Set // clientes que ya mandaron sus conteos: lo que llegue de ellos se descarta
	wal                 *persistence.WAL
	err                 error
}

// un mensaje a mandar, a los reducers o al join average
type output struct {
	exchange string
	keys     []string
	body     []byte
}

func NewAccumulator(config AccumulatorConfig) (*Accumulator, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	a := &Accumulator{
		accumulatorID:       config.AccumulatorID,
		stopwordsAmount:     config.StopwordsAmount,
		outputExchange:      config.OutputReducerExchange,
		reducerKeys:         keys(config.ReducerPrefix, config.ReducerAmount),
		joinAverageExchange: config.OutputJoinAverageExchange,
		joinAverageKeys:     keys(config.JoinAveragePrefix, config.JoinAverageAmount),
		clients:             make(map[string]*clientState),
		closed:              closed.New(),
	}
	// en el restore se aplica al estado y la salida se tira: ya se publico antes de loggear
	wal, err := persistence.OpenAndRestore(config.WalPath, func(data []byte) error {
		_, err := a.apply(data)
		return err
	}, &persistence.Snapshots{Encode: a.encodeState, Load: a.loadState})
	if err != nil {
		return nil, err
	}
	a.wal = wal
	mom, err := a.setUpRabbitCommunication(config)
	if err != nil {
		wal.Close()
		return nil, err
	}
	a.mom = mom
	return a, nil
}

func validateConfig(config AccumulatorConfig) error {
	if config.StopwordsAmount < 1 {
		return errors.New("accumulator needs STOPWORDS_AMOUNT")
	}
	if config.WalPath == "" {
		return errors.New("accumulator needs WAL_PATH")
	}
	if config.OutputReducerExchange == "" || config.ReducerPrefix == "" || config.ReducerAmount < 1 {
		return errors.New("accumulator needs OUTPUT_REDUCER_EXCHANGE, REDUCER_PREFIX and REDUCER_AMOUNT")
	}
	if config.OutputJoinAverageExchange == "" || config.JoinAveragePrefix == "" || config.JoinAverageAmount < 1 {
		return errors.New("accumulator needs OUTPUT_JOIN_AVERAGE_EXCHANGE, JOIN_AVERAGE_PREFIX and JOIN_AVERAGE_AMOUNT")
	}
	return nil
}

func (a *Accumulator) setUpRabbitCommunication(config AccumulatorConfig) (middleware.MultiRabbitMiddleware, error) {
	mom, err := middleware.CreateMultiRabbitMiddleware(middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
	})
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s_%d", config.AccumulatorPrefix, config.AccumulatorID)
	if err := mom.AddInputExchange(config.InputStopwordsExchange, middleware.Direct, []string{key}, a.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(a.outputExchange, middleware.Direct, a.reducerKeys); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(a.joinAverageExchange, middleware.Direct, a.joinAverageKeys); err != nil {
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

func (a *Accumulator) Run() error {
	defer a.wal.Close()
	defer a.mom.Close()
	if err := a.mom.StartConsuming(); err != nil {
		return err
	}
	return a.err
}

func (a *Accumulator) Shutdown() {
	_ = a.mom.StopConsuming()
}

// por mensaje: aplicar -> publicar conteos, EOF y parcial (si con este llegaron los EOF de todos los stopwords) -> append -> fsync -> ack
func (a *Accumulator) callback(msg middleware.Message, ack func(), nack func()) {
	if a.err != nil {
		return // ya fallo: no se ackea, al cerrar la conexion rabbit lo reentrega
	}
	data := []byte(msg.Body)
	outputs, err := a.apply(data)
	if err != nil {
		slog.Error("Handling message", "err", err)
		nack()
		return
	}
	for _, out := range outputs {
		if err := a.mom.Publish(out.exchange, out.keys, middleware.Message{Body: string(out.body)}); err != nil {
			a.fail(err)
			return
		}
	}
	if err := a.wal.Append(data); err != nil {
		a.fail(err)
		return
	}
	if err := a.wal.Sync(); err != nil {
		a.fail(err)
		return
	}
	ack()
}

// fail deja de consumir sin ackear: el nodo muere, el monitor lo levanta y con el Restore sigue
func (a *Accumulator) fail(err error) {
	slog.Error("Stopping accumulator", "err", err)
	a.err = err
	_ = a.mom.StopConsuming()
}

// apply aplica el mensaje al estado en memoria y devuelve lo que hay que mandar, nunca manda: lo usa tambien el Restore
func (a *Accumulator) apply(data []byte) ([]output, error) {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return nil, err
	}

	switch op {
	case inner.OpWords:
		batch, err := inner.DecodeWords(data)
		if err != nil {
			return nil, err
		}
		for _, words := range batch {
			a.handleWords(words)
		}
		return nil, nil
	case inner.OpEndOfRecords:
		header, sender, err := inner.DecodeEndOfRecords(data)
		if err != nil {
			return nil, err
		}
		return a.handleEndOfRecords(header, sender), nil
	case inner.OpClientDisconnect:
		header, err := inner.DecodeClientDisconnect(data)
		if err != nil {
			return nil, err
		}
		return a.handleClientDisconnect(header), nil
	default:
		return nil, inner.ErrUnexpectedOpcode
	}
}

// las palabras de un abstract ya vienen sin repetidos, asi que cada una suma un abstract
func (a *Accumulator) handleWords(words inner.Words) {
	if a.closed.Has(words.Header.ClientID) {
		slog.Warn("Discarded, client already closed", "client", words.Header.ClientID, "type", "words", "words", len(words.Words))
		return // el cliente ya cerro, palabras repetidas de un stopwords que se cayo y volvio
	}
	state := a.client(words.Header.ClientID)
	if state.processed.Seen(words.Header.Seq) {
		slog.Info("Duplicate words discarded", "client", words.Header.ClientID, "seq", words.Header.Seq, "words", len(words.Words))
		return
	}
	for _, word := range words.Words {
		state.counts[word]++
	}

	modified, err := parquet_row.ParseDate(words.DateModified)
	if err == nil && modified.Before(cutoff) { // la fecha invalida ya la avisa q1
		state.partialAverage.Words += uint64(len(words.Words))
		state.partialAverage.Abstracts++
	}
	state.processed.Mark(words.Header.Seq)
}

// handleEndOfRecords devuelve los conteos, el EOF para los reducers y el parcial para el join average
// si con este EOF se completo el cliente
func (a *Accumulator) handleEndOfRecords(header inner.Header, sender int) []output {
	if a.closed.Has(header.ClientID) {
		return nil // el cliente ya cerro, EOF repetido o tardio
	}
	state := a.client(header.ClientID)
	state.stopwords.Add(sender)
	if !state.stopwords.TryFinish() {
		return nil
	}
	slog.Info("End of words", "client", header.ClientID, "words", len(state.counts))

	// ya no llega nada mas de este cliente (salvo repetidos): se borra su estado y queda la lapida
	delete(a.clients, header.ClientID)
	a.closed.Add(header.ClientID)
	outputs := a.countsOutputs(header, state.counts)
	outputs = append(outputs, output{exchange: a.outputExchange, keys: a.reducerKeys, body: inner.EncodeEndOfRecords(header, a.accumulatorID)})

	// todos los parciales de un cliente van al mismo join average; el parcial hace de EOF
	key := a.joinAverageKeys[route(header.ClientID, len(a.joinAverageKeys))]
	body := inner.EncodePartialAverage(header, state.partialAverage, a.accumulatorID)
	return append(outputs, output{exchange: a.joinAverageExchange, keys: []string{key}, body: body})
}

func (a *Accumulator) handleClientDisconnect(header inner.Header) []output {
	if a.closed.Has(header.ClientID) {
		return nil // el cliente ya cerro, disconnect repetido o tardio
	}
	state, hadState := a.clients[header.ClientID]
	words := 0
	if hadState {
		words = len(state.counts)
	}
	slog.Info("Client disconnected, deleting its state", "client", header.ClientID, "had_state", hadState, "words", words)
	delete(a.clients, header.ClientID)
	a.closed.Add(header.ClientID)

	body := inner.EncodeClientDisconnect(header)
	// a todos los reducers, que se reparten las palabras. al join average le llegan todos los
	// parciales del cliente, asi que alcanza con el que le toca por su id
	key := a.joinAverageKeys[route(header.ClientID, len(a.joinAverageKeys))]
	return []output{
		{exchange: a.outputExchange, keys: a.reducerKeys, body: body},
		{exchange: a.joinAverageExchange, keys: []string{key}, body: body},
	}
}

// la misma palabra de un cliente va siempre al mismo reducer, venga del accumulator que venga.
// Las palabras se ordenan antes de partir en chunks: el map se recorre en orden al azar y si se reenvia
// despues de una caida cada chunk tiene que salir con las mismas palabras
func (a *Accumulator) countsOutputs(header inner.Header, counts map[string]uint32) []output {
	words := make([]string, 0, len(counts))
	for word := range counts {
		words = append(words, word)
	}
	slices.Sort(words)

	byReducer := make([][]inner.WordCount, len(a.reducerKeys))
	for _, word := range words {
		i := route(header.ClientID+"|"+word, len(a.reducerKeys))
		byReducer[i] = append(byReducer[i], inner.WordCount{Word: word, Count: counts[word]})
	}
	var outputs []output
	// se parte a mano y no con el batcher: sale todo junto en el EOF, y el indice del chunk es su id de dedup
	for i, list := range byReducer {
		for index := 0; len(list) > 0; index++ {
			chunk := list[:min(len(list), maxCountsPerMessage)]
			list = list[len(chunk):]
			outputs = append(outputs, output{exchange: a.outputExchange, keys: []string{a.reducerKeys[i]}, body: inner.EncodeWordCounts(header, chunk, a.accumulatorID, index)})
		}
	}
	return outputs
}

func (a *Accumulator) client(clientID string) *clientState {
	state, ok := a.clients[clientID]
	if !ok {
		state = &clientState{counts: make(map[string]uint32), stopwords: barrier.New(a.stopwordsAmount), processed: dedup.New()}
		a.clients[clientID] = state
	}
	return state
}

func route(hashKey string, amount int) int {
	return int(crc32.ChecksumIEEE([]byte(hashKey)) % uint32(amount))
}

// encodeState escribe el estado de los clientes abiertos y los cerrados para el snapshot del wal
func (a *Accumulator) encodeState() []byte {
	var w codec.Writer
	w.Uint32(uint32(len(a.clients)))
	for clientID, state := range a.clients {
		w.String(clientID)
		state.stopwords.EncodeTo(&w)
		w.Uint32(uint32(len(state.counts)))
		for word, count := range state.counts {
			w.String(word)
			w.Uint32(count)
		}
		w.Uint64(state.partialAverage.Words)
		w.Uint64(state.partialAverage.Abstracts)
		state.processed.EncodeTo(&w)
	}
	a.closed.Prune()
	a.closed.EncodeTo(&w)
	return w.Bytes()
}

// loadState reemplaza el estado por el de un snapshot escrito con encodeState
func (a *Accumulator) loadState(data []byte) error {
	r := codec.NewReader(data)
	clients := make(map[string]*clientState)
	for range r.Len() {
		clientID := r.String()
		state := &clientState{stopwords: barrier.Decode(r), counts: make(map[string]uint32)}
		for range r.Len() {
			word := r.String()
			state.counts[word] = r.Uint32()
		}
		state.partialAverage.Words = r.Uint64()
		state.partialAverage.Abstracts = r.Uint64()
		state.processed = dedup.Decode(r)
		clients[clientID] = state
	}
	closedClients := closed.Decode(r)
	if err := r.Err(); err != nil {
		return err
	}
	a.clients = clients
	a.closed = closedClients
	return nil
}
