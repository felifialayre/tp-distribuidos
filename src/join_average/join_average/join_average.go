package join_average

import (
	"errors"
	"fmt"
	"log/slog"
	"math"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/closed"
	"tp-distribuidos/common/codec"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/persistence"
	"tp-distribuidos/common/protocol/inner"
)

type JoinAverageConfig struct {
	// sumas parciales que llegan de los accumulators, su key es JoinAveragePrefix + JoinAverageID
	InputAccumulatorExchange string
	JoinAveragePrefix        string
	JoinAverageID            int

	// cuantos accumulators (replicas) mandan su parcial, uno por cliente cada uno
	AccumulatorAmount int

	// promedio a todos los above average filters, keys: AboveAveragePrefix + ID (recorriendo AboveAverageAmount)
	OutputAboveAverageExchange string
	AboveAveragePrefix         string
	AboveAverageAmount         int

	MomHost string
	MomPort int

	WalPath string
}

// Los parciales se guardan uno por accumulator y se suman al completarse, en vez de
// ir sumandolos al llegar, un accumulator que se cayo puede republicar el suyo, y
// sumado dos veces corrompe el promedio.
type clientState struct {
	partials     []inner.PartialAverage // indexado por accumulator
	accumulators *barrier.Barrier
}

type JoinAverage struct {
	mom               middleware.MultiRabbitMiddleware
	accumulatorAmount int
	outputExchange    string
	aboveAverageKeys  []string
	clients           map[string]*clientState
	closed            *closed.Set // clientes que ya mandaron su promedio: lo que llegue de ellos se descarta
	wal               *persistence.WAL
	err               error
}

func NewJoinAverage(config JoinAverageConfig) (*JoinAverage, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	j := &JoinAverage{
		accumulatorAmount: config.AccumulatorAmount,
		outputExchange:    config.OutputAboveAverageExchange,
		aboveAverageKeys:  keys(config.AboveAveragePrefix, config.AboveAverageAmount),
		clients:           make(map[string]*clientState),
		closed:            closed.New(),
	}
	// el estado se reconstruye antes de consumir: se reaplican los mensajes del wal sin publicar nada
	wal, err := persistence.OpenAndRestore(config.WalPath, func(data []byte) error {
		_, err := j.apply(data)
		return err
	}, &persistence.Snapshots{Encode: j.encodeState, Load: j.loadState})
	if err != nil {
		return nil, err
	}
	j.wal = wal
	mom, err := j.setUpRabbitCommunication(config)
	if err != nil {
		wal.Close()
		return nil, err
	}
	j.mom = mom
	return j, nil
}

func validateConfig(config JoinAverageConfig) error {
	if config.AccumulatorAmount < 1 {
		return errors.New("join average needs ACCUMULATOR_AMOUNT")
	}
	if config.WalPath == "" {
		return errors.New("join average needs WAL_PATH")
	}
	if config.OutputAboveAverageExchange == "" || config.AboveAveragePrefix == "" || config.AboveAverageAmount < 1 {
		return errors.New("join average needs OUTPUT_ABOVE_AVERAGE_EXCHANGE, ABOVE_AVERAGE_PREFIX and ABOVE_AVERAGE_AMOUNT")
	}
	return nil
}

func (j *JoinAverage) setUpRabbitCommunication(config JoinAverageConfig) (middleware.MultiRabbitMiddleware, error) {
	mom, err := middleware.CreateMultiRabbitMiddleware(middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
	})
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s_%d", config.JoinAveragePrefix, config.JoinAverageID)
	if err := mom.AddInputExchange(config.InputAccumulatorExchange, middleware.Direct, []string{key}, j.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(j.outputExchange, middleware.Direct, j.aboveAverageKeys); err != nil {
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

func (j *JoinAverage) Run() error {
	defer j.wal.Close()
	defer j.mom.Close()
	if err := j.mom.StartConsuming(); err != nil {
		return err
	}
	return j.err
}

func (j *JoinAverage) Shutdown() {
	_ = j.mom.StopConsuming()
}

// por mensaje: aplicar -> publicar (si completo) -> append -> fsync -> ack.
func (j *JoinAverage) callback(msg middleware.Message, ack func(), nack func()) {
	if j.err != nil {
		return // el wal fallo: no se ackea, al cerrar la conexion rabbit lo reentrega
	}
	data := []byte(msg.Body)
	body, err := j.apply(data)
	if err != nil {
		slog.Error(logmsg.HandlingMessage, "err", err)
		nack()
		return
	}
	if body != nil {
		if err := j.mom.Publish(j.outputExchange, j.aboveAverageKeys, middleware.Message{Body: string(body)}); err != nil {
			j.fail(err)
			return
		}
	}
	if err := j.wal.Append(data); err != nil {
		j.fail(err)
		return
	}
	if err := j.wal.Sync(); err != nil {
		j.fail(err)
		return
	}
	ack()
}

// fail deja de consumir sin ackear: el nodo muere, el monitor lo levanta y con el Restore sigue
func (j *JoinAverage) fail(err error) {
	slog.Error("Stopping join average", "err", err)
	j.err = err
	_ = j.mom.StopConsuming()
}

// apply aplica el mensaje al estado en memoria. Si con este se completa el cliente devuelve
// el promedio a publicar, nunca publica: lo usa tambien el Restore
func (j *JoinAverage) apply(data []byte) ([]byte, error) {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return nil, err
	}
	switch op {
	case inner.OpPartialAverage:
		header, partial, sender, err := inner.DecodePartialAverage(data)
		if err != nil {
			return nil, err
		}
		return j.handlePartialAverage(header, partial, sender), nil
	case inner.OpClientDisconnect:
		header, err := inner.DecodeClientDisconnect(data)
		if err != nil {
			return nil, err
		}
		j.handleClientDisconnect(header)
		return nil, nil
	default:
		return nil, inner.ErrUnexpectedOpcode
	}
}

// guarda el parcial de un accumulator; con los de todos devuelve el total para los above average filters
func (j *JoinAverage) handlePartialAverage(header inner.Header, partial inner.PartialAverage, sender int) []byte {
	if j.closed.Has(header.ClientID) {
		return nil // el cliente ya cerro, parcial repetido o tardio
	}
	state, ok := j.clients[header.ClientID]
	if !ok {
		state = &clientState{
			partials:     make([]inner.PartialAverage, j.accumulatorAmount),
			accumulators: barrier.New(j.accumulatorAmount),
		}
		j.clients[header.ClientID] = state
	}
	if state.accumulators.Add(sender) {
		state.partials[sender] = partial
	}
	if !state.accumulators.TryFinish() {
		return nil // faltan accumulators por terminar
	}

	var words, abstracts uint64
	for _, p := range state.partials {
		words += p.Words
		abstracts += p.Abstracts
	}
	// ya no llega nada mas de este cliente (salvo repetidos): se borra su estado y queda la lapida
	delete(j.clients, header.ClientID)
	j.closed.Add(header.ClientID)

	average := inner.Average{Value: math.Inf(1)} // sin abstracts anteriores a 2021 ningun articulo lo supera
	if abstracts > 0 {
		average.Value = float64(words) / float64(abstracts)
	}
	slog.Info("Average ready", "client", header.ClientID, "average", average.Value, "abstracts", abstracts)

	return inner.EncodeAverage(header, average)
}

func (j *JoinAverage) handleClientDisconnect(header inner.Header) {
	if j.closed.Has(header.ClientID) {
		return // el cliente ya cerro, disconnect repetido o tardio
	}
	_, hadState := j.clients[header.ClientID]
	slog.Info(logmsg.ClientDisconnected, "client", header.ClientID, "had_state", hadState)
	delete(j.clients, header.ClientID)
	j.closed.Add(header.ClientID)
}

// encodeState escribe el estado de los clientes abiertos y los cerrados para el snapshot del wal
func (j *JoinAverage) encodeState() []byte {
	var w codec.Writer
	w.Uint32(uint32(len(j.clients)))
	for clientID, state := range j.clients {
		w.String(clientID)
		state.accumulators.EncodeTo(&w)
		w.Uint32(uint32(len(state.partials)))
		for _, partial := range state.partials {
			w.Uint64(partial.Words)
			w.Uint64(partial.Abstracts)
		}
	}
	j.closed.Prune()
	j.closed.EncodeTo(&w)
	return w.Bytes()
}

// loadState reemplaza el estado por el de un snapshot escrito con encodeState
func (j *JoinAverage) loadState(data []byte) error {
	r := codec.NewReader(data)
	clients := make(map[string]*clientState)
	for range r.Len() {
		clientID := r.String()
		state := &clientState{accumulators: barrier.Decode(r)}
		state.partials = make([]inner.PartialAverage, r.Len())
		for i := range state.partials {
			state.partials[i].Words = r.Uint64()
			state.partials[i].Abstracts = r.Uint64()
		}
		clients[clientID] = state
	}
	closedClients := closed.Decode(r)
	if err := r.Err(); err != nil {
		return err
	}
	j.clients = clients
	j.closed = closedClients
	return nil
}
