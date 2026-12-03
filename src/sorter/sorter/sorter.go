package sorter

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
	"tp-distribuidos/common/ranking"
)

type SorterConfig struct {
	// tops parciales que llegan de los reducers, su key es SorterPrefix + SorterID
	InputReducerExchange string
	SorterPrefix         string
	SorterID             int

	// cuantos reducers (replicas) mandan su top, cada uno manda su propio EndOfRecords
	ReducerAmount int

	// resultado de Q4, directo al gateway
	OutputGatewayExchange string

	MomHost string
	MomPort int

	WalPath string
}

type clientState struct {
	top       *ranking.TopN
	reducers  *barrier.Barrier
	processed *dedup.Set
}

type Sorter struct {
	mom           middleware.MultiRabbitMiddleware
	sorterID      int
	reducerAmount int
	outputGateway string
	clients       map[string]*clientState
	closed        *closed.Set // clientes que ya mandaron su top: lo que llegue de ellos se descarta
	wal           *persistence.WAL
	err           error // si fallo el wal o un publish: deja de procesar y ackear, Run lo devuelve y el nodo muere
}

// un mensaje a mandar al gateway
type output struct {
	gatewayID string
	body      []byte
}

func NewSorter(config SorterConfig) (*Sorter, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	s := &Sorter{
		sorterID:      config.SorterID,
		reducerAmount: config.ReducerAmount,
		outputGateway: config.OutputGatewayExchange,
		clients:       make(map[string]*clientState),
		closed:        closed.New(),
	}
	// en el restore se aplica al estado y la salida se tira: ya se publico antes de loggear
	wal, err := persistence.OpenAndRestore(config.WalPath, func(data []byte) error {
		_, err := s.apply(data)
		return err
	}, &persistence.Snapshots{Encode: s.encodeState, Load: s.loadState})
	if err != nil {
		return nil, err
	}
	s.wal = wal
	mom, err := s.setUpRabbitCommunication(config)
	if err != nil {
		wal.Close()
		return nil, err
	}
	s.mom = mom
	return s, nil
}

func validateConfig(config SorterConfig) error {
	if config.ReducerAmount < 1 {
		return errors.New("sorter needs REDUCER_AMOUNT")
	}
	if config.OutputGatewayExchange == "" {
		return errors.New("sorter needs OUTPUT_GATEWAY_EXCHANGE")
	}
	if config.WalPath == "" {
		return errors.New("sorter needs WAL_PATH")
	}
	return nil
}

func (s *Sorter) setUpRabbitCommunication(config SorterConfig) (middleware.MultiRabbitMiddleware, error) {
	mom, err := middleware.CreateMultiRabbitMiddleware(middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
	})
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s_%d", config.SorterPrefix, config.SorterID)
	if err := mom.AddInputExchange(config.InputReducerExchange, middleware.Direct, []string{key}, s.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(config.OutputGatewayExchange, middleware.Direct, nil); err != nil {
		mom.Close()
		return nil, err
	}
	return mom, nil
}

func (s *Sorter) Run() error {
	defer s.wal.Close()
	defer s.mom.Close()
	if err := s.mom.StartConsuming(); err != nil {
		return err
	}
	return s.err
}

func (s *Sorter) Shutdown() {
	_ = s.mom.StopConsuming()
}

// por mensaje: aplicar -> publicar el top y el EOF (si con este llegaron los EOF de todos los reducers) -> append -> fsync -> ack
func (s *Sorter) callback(msg middleware.Message, ack func(), nack func()) {
	if s.err != nil {
		return // ya fallo: no se ackea, al cerrar la conexion rabbit lo reentrega
	}
	data := []byte(msg.Body)
	outputs, err := s.apply(data)
	if err != nil {
		slog.Error(logmsg.HandlingMessage, "err", err)
		nack()
		return
	}
	for _, out := range outputs {
		if err := s.send(out.gatewayID, out.body); err != nil {
			s.fail(err)
			return
		}
	}
	if err := s.wal.Append(data); err != nil {
		s.fail(err)
		return
	}
	if err := s.wal.Sync(); err != nil {
		s.fail(err)
		return
	}
	ack()
}

// fail deja de consumir sin ackear: el nodo muere, el monitor lo levanta y con el Restore sigue
func (s *Sorter) fail(err error) {
	slog.Error("Stopping sorter", "err", err)
	s.err = err
	_ = s.mom.StopConsuming()
}

// apply aplica el mensaje al estado en memoria y devuelve lo que hay que mandar, nunca manda: lo usa tambien el Restore
func (s *Sorter) apply(data []byte) ([]output, error) {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return nil, err
	}

	switch op {
	case inner.OpWordCounts:
		header, counts, sender, _, err := inner.DecodeWordCounts(data)
		if err != nil {
			return nil, err
		}
		s.handleWordCounts(header, counts, sender)
		return nil, nil
	case inner.OpEndOfRecords:
		header, sender, err := inner.DecodeEndOfRecords(data)
		if err != nil {
			return nil, err
		}
		return s.handleEndOfRecords(header, sender), nil
	case inner.OpClientDisconnect:
		header, err := inner.DecodeClientDisconnect(data)
		if err != nil {
			return nil, err
		}
		s.handleClientDisconnect(header)
		return nil, nil
	default:
		return nil, inner.ErrUnexpectedOpcode
	}
}

func (s *Sorter) handleWordCounts(header inner.Header, counts []inner.WordCount, sender int) {
	if s.closed.Has(header.ClientID) {
		slog.Warn(logmsg.DiscardedClientClosed, "client", header.ClientID, "type", "wordCounts", "counts", len(counts))
		return // el cliente ya cerro, top repetido de un reducer que se cayo y volvio
	}
	state := s.client(header.ClientID)
	// cada reducer manda un solo top parcial por cliente, asi que el emisor nombra al mensaje
	if state.processed.Seen(uint64(sender)) {
		slog.Info("Duplicate partial top discarded", "client", header.ClientID, "reducer", sender, "counts", len(counts))
		return
	}
	for _, wc := range counts {
		state.top.Add(wc)
	}
	state.processed.Mark(uint64(sender))
}

// handleEndOfRecords devuelve el top y el EOF para el gateway si con este EOF se completo el cliente
func (s *Sorter) handleEndOfRecords(header inner.Header, sender int) []output {
	if s.closed.Has(header.ClientID) {
		return nil // el cliente ya cerro, EOF repetido o tardio
	}
	state := s.client(header.ClientID)
	state.reducers.Add(sender)
	if !state.reducers.TryFinish() {
		return nil
	}
	slog.Info("Top 20 ready", "client", header.ClientID)

	items := state.top.Items()
	// ya no llega nada mas de este cliente (salvo repetidos): se borra su estado y queda la lapida
	delete(s.clients, header.ClientID)
	s.closed.Add(header.ClientID)
	var outputs []output
	if len(items) > 0 {
		outputs = append(outputs, output{gatewayID: header.GatewayID, body: inner.EncodeQ4Result(header, items, s.sorterID)})
	}
	return append(outputs, output{gatewayID: header.GatewayID, body: inner.EncodeEndOfResults(header, inner.Q4, s.sorterID)})
}

// handleClientDisconnect borra el estado del cliente que se desconecto sin terminar de mandar sus filas
func (s *Sorter) handleClientDisconnect(header inner.Header) {
	if s.closed.Has(header.ClientID) {
		return // el cliente ya cerro, disconnect repetido o tardio
	}
	_, hadState := s.clients[header.ClientID]
	slog.Info(logmsg.ClientDisconnected, "client", header.ClientID, "had_state", hadState)
	delete(s.clients, header.ClientID)
	s.closed.Add(header.ClientID)
}

func (s *Sorter) client(clientID string) *clientState {
	state, ok := s.clients[clientID]
	if !ok {
		state = &clientState{top: ranking.NewTopN(ranking.TopSize), reducers: barrier.New(s.reducerAmount), processed: dedup.New()}
		s.clients[clientID] = state
	}
	return state
}

func (s *Sorter) send(gatewayID string, body []byte) error {
	return s.mom.Publish(s.outputGateway, []string{gatewayID}, middleware.Message{Body: string(body)})
}

// encodeState escribe el estado para el snapshot del wal: los clientes abiertos y las lapidas
// de los cerrados. Antes poda las lapidas vencidas, asi tampoco quedan en disco
func (s *Sorter) encodeState() []byte {
	var w codec.Writer
	w.Uint32(uint32(len(s.clients)))
	for clientID, state := range s.clients {
		w.String(clientID)
		state.reducers.EncodeTo(&w)
		state.top.EncodeTo(&w)
		state.processed.EncodeTo(&w)
	}
	s.closed.Prune()
	s.closed.EncodeTo(&w)
	return w.Bytes()
}

// loadState reemplaza el estado por el de un snapshot escrito con encodeState
func (s *Sorter) loadState(data []byte) error {
	r := codec.NewReader(data)
	clients := make(map[string]*clientState)
	for range r.Len() {
		clientID := r.String()
		clients[clientID] = &clientState{
			reducers:  barrier.Decode(r),
			top:       ranking.Decode(r),
			processed: dedup.Decode(r),
		}
	}
	closedClients := closed.Decode(r)
	if err := r.Err(); err != nil {
		return err
	}
	s.clients = clients
	s.closed = closedClients
	return nil
}
