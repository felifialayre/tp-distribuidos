package join

import (
	"errors"
	"fmt"
	"log/slog"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/batch"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/protocol/inner"
)

type Config struct {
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
}

type Join struct {
	mom                   middleware.MultiRabbitMiddleware
	joinID                int // con el que firma los EndOfResults que emite
	stopwordsAmount       int
	outputGatewayExchange string
	// la key es el header: dice cliente y gateway. Deberia ser solo del gateway a priori, pero creo que
	// esto puede no cambiar mucho asi que lo dejo asi por ahora
	gatewayBatcher *batch.Batcher[inner.Header, string]
	batches        *batch.MultiBatcher // maneja cuando mandar y los acks
	clients        map[string]*clientState
}

func NewJoin(config Config) (*Join, error) {
	if config.StopwordsAmount < 1 {
		return nil, errors.New("join needs STOPWORDS_AMOUNT")
	}
	if config.OutputGatewayExchange == "" {
		return nil, errors.New("join needs OUTPUT_GATEWAY_EXCHANGE")
	}
	if config.BatchBytes < 1 {
		return nil, errors.New("join needs BATCH_BYTES")
	}
	j := &Join{
		joinID:                config.JoinID,
		stopwordsAmount:       config.StopwordsAmount,
		outputGatewayExchange: config.OutputGatewayExchange,
		clients:               make(map[string]*clientState),
	}
	mom, err := j.setUpRabbitCommunication(config)
	if err != nil {
		return nil, err
	}
	j.mom = mom
	j.gatewayBatcher = batch.NewBatcher(config.BatchBytes, inner.Q3WordSize, j.publishQ3Result)
	j.batches = batch.NewMultiBatcher(middleware.DefaultPrefetch, j.gatewayBatcher)
	return j, nil
}

func (j *Join) setUpRabbitCommunication(config Config) (middleware.MultiRabbitMiddleware, error) {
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
	if err := mom.AddOutputExchange(config.OutputGatewayExchange, middleware.Direct); err != nil {
		mom.Close()
		return nil, err
	}
	return mom, nil
}

func (j *Join) Run() error {
	defer j.mom.Close()
	return j.mom.StartConsuming()
}

func (j *Join) Shutdown() {
	_ = j.mom.StopConsuming()
}

func (j *Join) callback(msg middleware.Message, ack func(), nack func()) {
	if err := j.handleMessage([]byte(msg.Body)); err != nil {
		slog.Error("Handling message", "err", err)
		nack()
		return
	}

	if err := j.batches.Done(ack); err != nil {
		slog.Error("Flushing gateway batches", "err", err)
	}
}

func (j *Join) handleMessage(data []byte) error {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return err
	}

	switch op {
	case inner.OpLangWordGroups:
		groups, err := inner.DecodeLangWordGroups(data)
		if err != nil {
			return err
		}
		for _, group := range groups {
			if err := j.handleLangWords(group); err != nil {
				return err
			}
		}
		return nil
	case inner.OpEndOfRecords:
		header, sender, err := inner.DecodeEndOfRecords(data)
		if err != nil {
			return err
		}
		return j.handleEndOfRecords(header, sender)
	default:
		return inner.ErrUnexpectedOpcode
	}
}

// handleLangWords anota el idioma de cada palabra y manda las que ya aparecieron en ingles y en frances
func (j *Join) handleLangWords(group inner.LangWordGroup) error {
	header := group.Header
	if group.Lang != "en" && group.Lang != "fr" {
		return nil
	}
	state := j.client(header.ClientID)
	if state.stopwords.Finished() {
		slog.Warn("Descartado por cliente cerrado", "client", group.Header.ClientID, "tipo", "langWords", "lang", group.Lang, "palabras", len(group.Words))
		return nil // el cliente ya cerro, palabras repetidas de un stopwords que se cayo y volvio
	}

	for _, word := range group.Words {
		seen := state.words[word]
		if group.Lang == "en" {
			seen.en = true
		} else {
			seen.fr = true
		}
		if seen.en && seen.fr && !seen.sent {
			seen.sent = true
			j.gatewayBatcher.Add(header, word)
		}
		state.words[word] = seen
	}
	return nil
}

func (j *Join) publishQ3Result(header inner.Header, words []string) error {
	return j.send(header.GatewayID, inner.EncodeQ3Result(header, inner.Q3Result{Words: words}))
}

func (j *Join) handleEndOfRecords(header inner.Header, sender int) error {
	state := j.client(header.ClientID)
	if state.stopwords.Finished() {
		return nil // el cliente ya cerro, EOF repetido o tardio
	}
	state.stopwords.Add(sender)
	if !state.stopwords.TryFinish() {
		return nil // faltan replicas de stopwords por terminar
	}
	state.words = nil
	// las palabras que quedaron en los batches tienen que llegar al gateway antes que el EOF
	if err := j.batches.FlushAll(); err != nil {
		return err
	}
	return j.send(header.GatewayID, inner.EncodeEndOfResults(header, inner.Q3, j.joinID))
}

func (j *Join) client(clientID string) *clientState {
	state, ok := j.clients[clientID]
	if !ok {
		state = &clientState{words: make(map[string]languages), stopwords: barrier.New(j.stopwordsAmount)}
		j.clients[clientID] = state
	}
	return state
}

func (j *Join) send(gatewayID string, body []byte) error {
	return j.mom.Publish(j.outputGatewayExchange, []string{gatewayID}, middleware.Message{Body: string(body)})
}
