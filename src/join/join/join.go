package join

import (
	"errors"
	"fmt"
	"log/slog"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/batch"
	"tp-distribuidos/common/closed"
	"tp-distribuidos/common/codec"
	"tp-distribuidos/common/dedup"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/persistence"
	"tp-distribuidos/common/protocol/inner"
)

type JoinConfig struct {
	// palabras que llegan de stopwords; su key es JoinPrefix + JoinID
	InputStopwordsExchange string
	JoinPrefix             string
	JoinID                 int

	// cuantas replicas de stopwords mandan palabras: cada una manda su propio EndOfRecords
	StopwordsAmount int

	// resultado de Q3, directo al gateway
	OutputGatewayExchange string
	BatchBytes            int // tamano de los batches de palabras de Q3 que van al gateway

	MomHost string
	MomPort int

	WalPath string
}

// idiomas en los que ya se vio una palabra
type languages struct {
	en   bool
	fr   bool
	sent bool // si ya se mando
}

type clientState struct {
	words     map[string]languages
	stopwords *barrier.Barrier
	processed *dedup.Set
}

// lo que hay que mandar despues de aplicar un mensaje, el apply nunca manda
type output struct {
	results    []inner.ClientQ3Result // por fila, las palabras que completo: van al batcher
	eof        *inner.Header          // se completo la barrera: flush y EndOfResults
	disconnect bool
}

type Join struct {
	mom                   middleware.MultiRabbitMiddleware
	joinID                int // con el que firma los EndOfResults que emite
	stopwordsAmount       int
	outputGatewayExchange string
	// un batch por gateway, con las palabras de filas de varios clientes (cada una con su header)
	gatewayBatcher *batch.Batcher[string, inner.ClientQ3Result]
	batches        *batch.MultiBatcher // maneja cuando mandar y los acks
	clients        map[string]*clientState
	closed         *closed.Set // clientes que ya mandaron su EndOfResults: lo que llegue de ellos se descarta
	wal            *persistence.WAL
	err            error // si fallo un publish o el wal el nodo tiene que morir sin ackear nada mas
}

func NewJoin(config JoinConfig) (*Join, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	j := &Join{
		joinID:                config.JoinID,
		stopwordsAmount:       config.StopwordsAmount,
		outputGatewayExchange: config.OutputGatewayExchange,
		clients:               make(map[string]*clientState),
		closed:                closed.New(),
	}
	// en el restore se aplica al estado y la salida se tira: ya se publico antes de loggear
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
	j.gatewayBatcher = batch.NewBatcher(config.BatchBytes, inner.ClientQ3ResultSize, j.publishQ3Results)
	j.batches = batch.NewMultiBatcher(middleware.DefaultPrefetch, wal, j.gatewayBatcher)
	return j, nil
}

func validateConfig(config JoinConfig) error {
	if config.StopwordsAmount < 1 {
		return errors.New("join needs STOPWORDS_AMOUNT")
	}
	if config.OutputGatewayExchange == "" {
		return errors.New("join needs OUTPUT_GATEWAY_EXCHANGE")
	}
	if config.BatchBytes < 1 {
		return errors.New("join needs BATCH_BYTES")
	}
	if config.WalPath == "" {
		return errors.New("join needs WAL_PATH")
	}
	return nil
}

func (j *Join) setUpRabbitCommunication(config JoinConfig) (middleware.MultiRabbitMiddleware, error) {
	mom, err := middleware.CreateMultiRabbitMiddleware(middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
	})
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s_%d", config.JoinPrefix, config.JoinID)
	if err := mom.AddInputExchange(config.InputStopwordsExchange, middleware.Direct, []string{key}, j.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(config.OutputGatewayExchange, middleware.Direct, nil); err != nil {
		mom.Close()
		return nil, err
	}
	return mom, nil
}

func (j *Join) Run() error {
	defer j.wal.Close()
	defer j.mom.Close()
	if err := j.mom.StartConsuming(); err != nil {
		return err
	}
	return j.err
}

func (j *Join) Shutdown() {
	_ = j.mom.StopConsuming()
}

// el ack y el append al wal los maneja el MultiBatcher: publica, loggea, fsync y recien ahi ackea
func (j *Join) callback(msg middleware.Message, ack func(), nack func()) {
	if j.err != nil {
		return // ya fallo: no se ackea, al cerrar la conexion rabbit lo reentrega
	}
	data := []byte(msg.Body)
	out, err := j.apply(data)
	if err != nil {
		slog.Error(logmsg.HandlingMessage, "err", err)
		nack()
		return
	}
	for _, res := range out.results {
		j.gatewayBatcher.Add(res.Header.GatewayID, res)
	}
	if out.disconnect {
		if err := j.batches.Flush(); err != nil {
			j.fail(err)
			return
		}
	}
	if out.eof != nil {
		// las palabras que quedaron en los batches tienen que llegar al gateway antes que el EOF
		if err := j.batches.Flush(); err != nil {
			j.fail(err)
			return
		}
		if err := j.send(out.eof.GatewayID, inner.EncodeEndOfResults(*out.eof, inner.Q3, j.joinID)); err != nil {
			j.fail(err)
			return
		}
	}
	if err := j.batches.Done(ack, data); err != nil {
		j.fail(err)
	}
}

// fail deja de consumir sin ackear: el nodo muere, el monitor lo levanta y con el Restore sigue
func (j *Join) fail(err error) {
	slog.Error("Stopping join", "err", err)
	j.err = err
	_ = j.mom.StopConsuming()
}

// apply aplica el mensaje al estado en memoria y devuelve lo que hay que mandar, nunca manda: lo usa tambien el Restore
func (j *Join) apply(data []byte) (output, error) {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return output{}, err
	}

	switch op {
	case inner.OpLangWordGroups:
		groups, err := inner.DecodeLangWordGroups(data)
		if err != nil {
			return output{}, err
		}
		var out output
		for _, group := range groups {
			if words := j.handleLangWords(group); len(words) > 0 {
				out.results = append(out.results, inner.ClientQ3Result{Header: group.Header, Result: inner.Q3Result{Words: words}})
			}
		}
		return out, nil
	case inner.OpEndOfRecords:
		header, sender, err := inner.DecodeEndOfRecords(data)
		if err != nil {
			return output{}, err
		}
		if j.handleEndOfRecords(header, sender) {
			return output{eof: &header}, nil
		}
		return output{}, nil
	case inner.OpClientDisconnect:
		header, err := inner.DecodeClientDisconnect(data)
		if err != nil {
			return output{}, err
		}
		j.handleClientDisconnect(header)
		return output{disconnect: true}, nil
	default:
		return output{}, inner.ErrUnexpectedOpcode
	}
}

// handleLangWords anota el idioma de cada palabra y devuelve las que ya aparecieron en ingles y en frances
func (j *Join) handleLangWords(group inner.LangWordGroup) []string {
	header := group.Header
	if group.Lang != "en" && group.Lang != "fr" {
		return nil
	}
	if j.closed.Has(header.ClientID) {
		slog.Warn(logmsg.DiscardedClientClosed, "client", group.Header.ClientID, "type", "langWords", "lang", group.Lang, "words", len(group.Words))
		return nil // el cliente ya cerro, palabras repetidas de un stopwords que se cayo y volvio
	}
	state := j.client(header.ClientID)
	if state.processed.Seen(header.Seq) {
		slog.Info("Duplicate word group discarded", "client", header.ClientID, "seq", header.Seq, "lang", group.Lang, "words", len(group.Words))
		return nil
	}

	var ready []string
	for _, word := range group.Words {
		seen := state.words[word]
		if group.Lang == "en" {
			seen.en = true
		} else {
			seen.fr = true
		}
		if seen.en && seen.fr && !seen.sent {
			seen.sent = true
			ready = append(ready, word)
		}
		state.words[word] = seen
	}
	state.processed.Mark(header.Seq)
	return ready
}

func (j *Join) publishQ3Results(gatewayID string, results []inner.ClientQ3Result) error {
	return j.send(gatewayID, inner.EncodeQ3Results(results, j.joinID))
}

// handleEndOfRecords devuelve true si con este EOF se completo el cliente
func (j *Join) handleEndOfRecords(header inner.Header, sender int) bool {
	if j.closed.Has(header.ClientID) {
		return false // el cliente ya cerro, EOF repetido o tardio
	}
	state := j.client(header.ClientID)
	state.stopwords.Add(sender)
	if !state.stopwords.TryFinish() {
		return false // faltan replicas de stopwords por terminar
	}
	// ya no llega nada mas de este cliente (salvo repetidos): se borra su estado y queda la lapida
	delete(j.clients, header.ClientID)
	j.closed.Add(header.ClientID)
	return true
}

func (j *Join) handleClientDisconnect(header inner.Header) {
	if j.closed.Has(header.ClientID) {
		return // el cliente ya cerro, disconnect repetido o tardio
	}
	_, hadState := j.clients[header.ClientID]
	slog.Info(logmsg.ClientDisconnected, "client", header.ClientID, "had_state", hadState)
	delete(j.clients, header.ClientID)
	j.closed.Add(header.ClientID)
}

func (j *Join) client(clientID string) *clientState {
	state, ok := j.clients[clientID]
	if !ok {
		state = &clientState{words: make(map[string]languages), stopwords: barrier.New(j.stopwordsAmount), processed: dedup.New()}
		j.clients[clientID] = state
	}
	return state
}

func (j *Join) send(gatewayID string, body []byte) error {
	return j.mom.Publish(j.outputGatewayExchange, []string{gatewayID}, middleware.Message{Body: string(body)})
}

// encodeState escribe el estado de los clientes abiertos y los cerrados para el snapshot del wal.
// el MultiBatcher no se guarda: Sync solo se llama desde commit(), con los batches ya mandados
func (j *Join) encodeState() []byte {
	var w codec.Writer
	w.Uint32(uint32(len(j.clients)))
	for clientID, state := range j.clients {
		w.String(clientID)
		state.stopwords.EncodeTo(&w)
		w.Uint32(uint32(len(state.words)))
		for word, langs := range state.words {
			w.String(word)
			w.Bool(langs.en)
			w.Bool(langs.fr)
			w.Bool(langs.sent)
		}
		state.processed.EncodeTo(&w)
	}
	j.closed.Prune()
	j.closed.EncodeTo(&w)
	return w.Bytes()
}

// loadState reemplaza el estado por el de un snapshot escrito con encodeState
func (j *Join) loadState(data []byte) error {
	r := codec.NewReader(data)
	clients := make(map[string]*clientState)
	for range r.Len() {
		clientID := r.String()
		state := &clientState{stopwords: barrier.Decode(r)}
		n := r.Len()
		state.words = make(map[string]languages, n)
		for range n {
			word := r.String()
			state.words[word] = languages{en: r.Bool(), fr: r.Bool(), sent: r.Bool()}
		}
		state.processed = dedup.Decode(r)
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
