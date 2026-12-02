package stopwords

import (
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"time"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/batch"
	"tp-distribuidos/common/closed"
	"tp-distribuidos/common/codec"
	"tp-distribuidos/common/dedup"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/parquet_row"
	"tp-distribuidos/common/persistence"
	"tp-distribuidos/common/protocol/inner"
)

// Q5: los abstracts desde esta fecha se comparan contra el promedio de los anteriores
var cutoff = time.Date(2021, time.January, 1, 0, 0, 0, 0, time.UTC)

type StopwordsConfig struct {
	// abstracts que llegan de los filters; su key es StopwordsPrefix + StopwordsID
	InputFilterExchange string
	StopwordsPrefix     string
	StopwordsID         int

	// cuantos filters (replicas) mandan abstracts: cada uno manda su propio EndOfRecords
	FilterAmount int

	// palabras con idioma al join, keys: JoinPrefix + ID (recorriendo JoinAmount)
	OutputJoinExchange string
	JoinPrefix         string
	JoinAmount         int

	// palabras a los accumulators (Q4), keys: AccumulatorPrefix + ID (recorriendo AccumulatorAmount)
	OutputAccumulatorExchange string
	AccumulatorPrefix         string
	AccumulatorAmount         int

	// articulos de 2021 en adelante al above average filter (Q5), keys: AboveAveragePrefix + ID (recorriendo AboveAverageAmount)
	OutputAboveAverageExchange string
	AboveAveragePrefix         string
	AboveAverageAmount         int

	// tamano de los batches que salen (join, accumulators y above average)
	BatchBytes int

	MomHost string
	MomPort int

	WalPath string
}

type StopwordsFilter struct {
	mom                middleware.MultiRabbitMiddleware
	stopwordsID        int // con el que firma los EOF que emite
	filterAmount       int
	outputJoinExchange string
	outputJoinKeys     []string
	joinBatcher        *batch.Batcher[string, inner.LangWordGroup]
	batches            *batch.MultiBatcher // maneja cuando mandar los batchers y los acks

	accumulatorBatcher  *batch.Batcher[string, inner.Words]
	aboveAverageBatcher *batch.Batcher[string, inner.ClientQ5Article]

	outputAccumulatorExchange string
	outputAccumulatorKeys     []string

	outputAboveAverageExchange string
	outputAboveAverageKeys     []string

	filterBarriers     map[string]*barrier.Barrier
	processedAbstracts map[string]*dedup.Set
	closed             *closed.Set // clientes que ya mandaron su EOF: lo que llegue de ellos se descarta
	wal                *persistence.WAL
	err                error
}

func NewStopwordsFilter(config StopwordsConfig) (*StopwordsFilter, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	s := &StopwordsFilter{
		stopwordsID:        config.StopwordsID,
		filterAmount:       config.FilterAmount,
		outputJoinExchange: config.OutputJoinExchange,
		outputJoinKeys:     keys(config.JoinPrefix, config.JoinAmount),

		outputAccumulatorExchange: config.OutputAccumulatorExchange,
		outputAccumulatorKeys:     keys(config.AccumulatorPrefix, config.AccumulatorAmount),

		outputAboveAverageExchange: config.OutputAboveAverageExchange,
		outputAboveAverageKeys:     keys(config.AboveAveragePrefix, config.AboveAverageAmount),

		filterBarriers:     make(map[string]*barrier.Barrier),
		processedAbstracts: make(map[string]*dedup.Set),
		closed:             closed.New(),
	}
	// el unico estado son las barreras, en el wal solo hay EOFs y disconnects: se aplican y la salida se tira, ya se publico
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
	s.joinBatcher = batch.NewBatcher(config.BatchBytes, inner.LangWordGroupSize, s.publishLangWordGroups)
	s.accumulatorBatcher = batch.NewBatcher(config.BatchBytes, inner.WordsSize, s.publishWords)
	s.aboveAverageBatcher = batch.NewBatcher(config.BatchBytes, inner.ClientQ5ArticleSize, s.publishQ5Articles)
	s.batches = batch.NewMultiBatcher(middleware.DefaultPrefetch, wal, s.joinBatcher, s.accumulatorBatcher, s.aboveAverageBatcher)
	return s, nil
}

func validateConfig(config StopwordsConfig) error {
	if config.FilterAmount < 1 {
		return errors.New("stopwords needs FILTER_AMOUNT")
	}
	if config.OutputJoinExchange == "" || config.JoinPrefix == "" || config.JoinAmount < 1 {
		return errors.New("stopwords needs OUTPUT_JOIN_EXCHANGE, JOIN_PREFIX and JOIN_AMOUNT")
	}
	if config.OutputAccumulatorExchange == "" || config.AccumulatorPrefix == "" || config.AccumulatorAmount < 1 {
		return errors.New("stopwords needs OUTPUT_ACCUMULATOR_EXCHANGE, ACCUMULATOR_PREFIX and ACCUMULATOR_AMOUNT")
	}
	if config.OutputAboveAverageExchange == "" || config.AboveAveragePrefix == "" || config.AboveAverageAmount < 1 {
		return errors.New("stopwords needs OUTPUT_ABOVE_AVERAGE_EXCHANGE, ABOVE_AVERAGE_PREFIX and ABOVE_AVERAGE_AMOUNT")
	}
	if config.BatchBytes < 1 {
		return errors.New("stopwords needs BATCH_BYTES")
	}
	if config.WalPath == "" {
		return errors.New("stopwords needs WAL_PATH")
	}
	return nil
}

func (s *StopwordsFilter) setUpRabbitCommunication(config StopwordsConfig) (middleware.MultiRabbitMiddleware, error) {
	mom, err := middleware.CreateMultiRabbitMiddleware(middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
	})
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s_%d", config.StopwordsPrefix, config.StopwordsID)
	if err := mom.AddInputExchange(config.InputFilterExchange, middleware.Direct, []string{key}, s.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(s.outputJoinExchange, middleware.Direct, s.outputJoinKeys); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(s.outputAccumulatorExchange, middleware.Direct, s.outputAccumulatorKeys); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(s.outputAboveAverageExchange, middleware.Direct, s.outputAboveAverageKeys); err != nil {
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

func (s *StopwordsFilter) Run() error {
	defer s.wal.Close()
	defer s.mom.Close()
	if err := s.mom.StartConsuming(); err != nil {
		return err
	}
	return s.err
}

func (s *StopwordsFilter) Shutdown() {
	_ = s.mom.StopConsuming()
}

// el ack y el append al wal los maneja el MultiBatcher: publica, loggea, fsync y recien ahi ackea.
// Los abstracts no cambian el estado (solo se filtran y se batchean), asi que solo se loggean los EOF
func (s *StopwordsFilter) callback(msg middleware.Message, ack func(), nack func()) {
	if s.err != nil {
		return // ya fallo: no se ackea, al cerrar la conexion rabbit lo reentrega
	}
	data := []byte(msg.Body)
	op, err := inner.ReadOpcode(data)
	if err != nil {
		slog.Error("Handling message", "err", err)
		nack()
		return
	}

	var entry []byte
	switch op {
	case inner.OpAbstracts:
		abstracts, err := inner.DecodeAbstracts(data)
		if err != nil {
			slog.Error("Handling message", "err", err)
			nack()
			return
		}
		// viene un batch de abstracts, pueden ser de distintos clientes
		for _, a := range abstracts {
			s.handleAbstract(a.Header, a.Abstract)
		}
	case inner.OpEndOfRecords, inner.OpClientDisconnect:
		// el apply dice si el cliente cerro con este mensaje, y el opcode que hay que reenviar
		closedClient, err := s.apply(data)
		if err != nil {
			slog.Error("Handling message", "err", err)
			nack()
			return
		}
		if closedClient != nil {
			if err := s.forwardClosed(op, *closedClient); err != nil {
				s.fail(err)
				return
			}
		}
		entry = data
	default:
		slog.Error("Handling message", "err", inner.ErrUnexpectedOpcode)
		nack()
		return
	}

	if err := s.batches.Done(ack, entry); err != nil {
		s.fail(err)
	}
}

// fail deja de consumir sin ackear: el nodo muere, el monitor lo levanta y con el Restore sigue
func (s *StopwordsFilter) fail(err error) {
	slog.Error("Stopping stopwords", "err", err)
	s.err = err
	_ = s.mom.StopConsuming()
}

// apply aplica un mensaje de control al estado del cliente y devuelve su header si con este cerro,
// nunca manda: lo usa tambien el Restore, que solo tiene los bytes del log y necesita el opcode para
// saber que aplicar. Los abstracts no pasan por aca, no cambian el estado
func (s *StopwordsFilter) apply(data []byte) (*inner.Header, error) {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return nil, err
	}

	switch op {
	case inner.OpEndOfRecords:
		header, sender, err := inner.DecodeEndOfRecords(data)
		if err != nil {
			return nil, err
		}
		if !s.handleEndOfRecords(header, sender) {
			return nil, nil
		}
		return &header, nil
	case inner.OpClientDisconnect:
		header, err := inner.DecodeClientDisconnect(data)
		if err != nil {
			return nil, err
		}
		if !s.handleClientDisconnect(header) {
			return nil, nil
		}
		return &header, nil
	default:
		return nil, inner.ErrUnexpectedOpcode
	}
}

// handleEndOfRecords suma el EOF de un filter a la barrera del cliente y devuelve true si con este
// se completo: ahi ya no llega nada mas de ese cliente (salvo repetidos), se borra su estado y queda la lapida
func (s *StopwordsFilter) handleEndOfRecords(header inner.Header, sender int) bool {
	if s.closed.Has(header.ClientID) {
		return false // el cliente ya cerro, EOF repetido o tardio
	}
	filters := s.filterBarrier(header.ClientID)
	filters.Add(sender)
	if !filters.TryFinish() {
		return false // faltan filters por terminar
	}
	s.forget(header.ClientID)
	return true
}

func (s *StopwordsFilter) handleClientDisconnect(header inner.Header) bool {
	if s.closed.Has(header.ClientID) {
		return false // el cliente ya cerro, disconnect repetido o tardio
	}
	_, hadState := s.filterBarriers[header.ClientID]
	slog.Info("Client disconnected, deleting its state", "client", header.ClientID, "had_state", hadState)
	s.forget(header.ClientID)
	return true
}

// forget borra el estado del cliente y le deja la lapida
func (s *StopwordsFilter) forget(clientID string) {
	delete(s.filterBarriers, clientID)
	delete(s.processedAbstracts, clientID)
	s.closed.Add(clientID)
}

func (s *StopwordsFilter) handleAbstract(header inner.Header, abstract inner.Abstract) {
	if s.closed.Has(header.ClientID) {
		slog.Warn("Discarded, client already closed", "client", header.ClientID, "type", "abstract", "url", abstract.URL)
		return // el cliente ya cerro, abstract repetido de un filter que se cayo y volvio
	}
	processed := s.abstractsProcessed(header.ClientID)
	if processed.Seen(header.Seq) {
		slog.Info("Duplicate abstract discarded", "client", header.ClientID, "seq", header.Seq, "url", abstract.URL)
		return
	}
	result := words(abstract.Text)
	s.sendQ5(header, abstract, len(result))
	s.sendQ4(header, abstract, result)
	s.sendToJoin(header, abstract, result)
	processed.Mark(header.Seq)
}

// los articulos de 2021 en adelante van al above average filter, elegido por url;
// los anteriores los suma el accumulator para el promedio
func (s *StopwordsFilter) sendQ5(header inner.Header, abstract inner.Abstract, count int) {
	modified, err := parquet_row.ParseDate(abstract.DateModified)
	if err != nil || modified.Before(cutoff) {
		return // la fecha invalida ya la avisa q1
	}
	key := route(abstract.URL, s.outputAboveAverageKeys)
	s.aboveAverageBatcher.Add(key, inner.ClientQ5Article{Header: header, Article: inner.Q5Article{URL: abstract.URL, Count: uint32(count)}})
}

func (s *StopwordsFilter) publishQ5Articles(routingKey string, articles []inner.ClientQ5Article) error {
	body := inner.EncodeQ5Articles(articles)
	return s.mom.Publish(s.outputAboveAverageExchange, []string{routingKey}, middleware.Message{Body: string(body)})
}

// todas las palabras de un abstract van al mismo accumulator, elegido por url.
// Se manda aunque no tenga palabras (luego del filtro de stopwords): si es anterior a 2021 igual cuenta para el promedio de Q5
func (s *StopwordsFilter) sendQ4(header inner.Header, abstract inner.Abstract, result []string) {
	key := route(abstract.URL, s.outputAccumulatorKeys)
	s.accumulatorBatcher.Add(key, inner.Words{Header: header, Words: result, DateModified: abstract.DateModified})
}

func (s *StopwordsFilter) publishWords(routingKey string, batch []inner.Words) error {
	body := inner.EncodeWords(batch)
	return s.mom.Publish(s.outputAccumulatorExchange, []string{routingKey}, middleware.Message{Body: string(body)})
}

// la misma palabra de un cliente va siempre a la misma replica del join.
// Las palabras se juntan en un batch por replica, que sale al llenarse o con el EOF
func (s *StopwordsFilter) sendToJoin(header inner.Header, abstract inner.Abstract, result []string) {
	// se separan las palabras del abstract por join y va un grupo a cada uno
	byJoin := make(map[string][]string)
	for _, word := range result {
		routingKey := route(header.ClientID+"|"+word, s.outputJoinKeys)
		byJoin[routingKey] = append(byJoin[routingKey], word)
	}
	for routingKey, words := range byJoin {
		s.joinBatcher.Add(routingKey, inner.LangWordGroup{Header: header, Lang: abstract.Lang, Words: words})
	}
}

func (s *StopwordsFilter) publishLangWordGroups(routingKey string, groups []inner.LangWordGroup) error {
	body := inner.EncodeLangWordGroups(groups)
	return s.mom.Publish(s.outputJoinExchange, []string{routingKey}, middleware.Message{Body: string(body)})
}

// forwardClosed reenvia hacia abajo el mensaje que cerro al cliente, el EOF o el disconnect segun
// el opcode que llego
func (s *StopwordsFilter) forwardClosed(op inner.Opcode, header inner.Header) error {
	var body []byte
	if op == inner.OpEndOfRecords {
		slog.Info("End of abstracts", "client", header.ClientID)
		body = inner.EncodeEndOfRecords(header, s.stopwordsID)
	} else {
		body = inner.EncodeClientDisconnect(header)
	}

	// lo que quedo en los batches tiene que llegar antes
	// se vacian todos los buffers: salen tambien palabras de otros clientes, que solo llegan antes
	if err := s.batches.Flush(); err != nil {
		return err
	}

	// le aviso a todas las replicas del join, de los accumulators y de los above average filters
	msg := middleware.Message{Body: string(body)}
	if err := s.mom.Publish(s.outputJoinExchange, s.outputJoinKeys, msg); err != nil {
		return err
	}
	if err := s.mom.Publish(s.outputAccumulatorExchange, s.outputAccumulatorKeys, msg); err != nil {
		return err
	}
	return s.mom.Publish(s.outputAboveAverageExchange, s.outputAboveAverageKeys, msg)
}

// abstractsProcessed devuelve los abstracts ya procesados del cliente, si no existe lo crea
func (s *StopwordsFilter) abstractsProcessed(clientID string) *dedup.Set {
	processed, ok := s.processedAbstracts[clientID]
	if !ok {
		processed = dedup.New()
		s.processedAbstracts[clientID] = processed
	}
	return processed
}

// filterBarrier devuelve la barrera de filters del cliente, si no existe la crea
func (s *StopwordsFilter) filterBarrier(clientID string) *barrier.Barrier {
	filters, ok := s.filterBarriers[clientID]
	if !ok {
		filters = barrier.New(s.filterAmount)
		s.filterBarriers[clientID] = filters
	}
	return filters
}

func route(hashKey string, keys []string) string {
	return keys[crc32.ChecksumIEEE([]byte(hashKey))%uint32(len(keys))]
}

// encodeState escribe las barreras de los clientes abiertos y los cerrados para el snapshot del wal.
// processedAbstracts no va: los abstracts no se loggean, asi que tampoco se reconstruye en el restore
func (s *StopwordsFilter) encodeState() []byte {
	var w codec.Writer
	w.Uint32(uint32(len(s.filterBarriers)))
	for clientID, filters := range s.filterBarriers {
		w.String(clientID)
		filters.EncodeTo(&w)
	}
	s.closed.Prune()
	s.closed.EncodeTo(&w)
	return w.Bytes()
}

// loadState reemplaza las barreras por las de un snapshot escrito con encodeState
func (s *StopwordsFilter) loadState(data []byte) error {
	r := codec.NewReader(data)
	filterBarriers := make(map[string]*barrier.Barrier)
	for range r.Len() {
		clientID := r.String()
		filterBarriers[clientID] = barrier.Decode(r)
	}
	closedClients := closed.Decode(r)
	if err := r.Err(); err != nil {
		return err
	}
	s.filterBarriers = filterBarriers
	s.closed = closedClients
	return nil
}
