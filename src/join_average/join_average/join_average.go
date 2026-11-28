package join_average

import (
	"errors"
	"fmt"
	"log/slog"
	"math"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/protocol/inner"
)

type Config struct {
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
}

func NewJoinAverage(config Config) (*JoinAverage, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	j := &JoinAverage{
		accumulatorAmount: config.AccumulatorAmount,
		outputExchange:    config.OutputAboveAverageExchange,
		aboveAverageKeys:  keys(config.AboveAveragePrefix, config.AboveAverageAmount),
		clients:           make(map[string]*clientState),
	}
	mom, err := j.setUpRabbitCommunication(config)
	if err != nil {
		return nil, err
	}
	j.mom = mom
	return j, nil
}

func validateConfig(config Config) error {
	if config.AccumulatorAmount < 1 {
		return errors.New("join average needs ACCUMULATOR_AMOUNT")
	}
	if config.OutputAboveAverageExchange == "" || config.AboveAveragePrefix == "" || config.AboveAverageAmount < 1 {
		return errors.New("join average needs OUTPUT_ABOVE_AVERAGE_EXCHANGE, ABOVE_AVERAGE_PREFIX and ABOVE_AVERAGE_AMOUNT")
	}
	return nil
}

func (j *JoinAverage) setUpRabbitCommunication(config Config) (middleware.MultiRabbitMiddleware, error) {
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
	if err := mom.AddOutputExchange(j.outputExchange, middleware.Direct); err != nil {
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
	defer j.mom.Close()
	return j.mom.StartConsuming()
}

func (j *JoinAverage) Shutdown() {
	_ = j.mom.StopConsuming()
}

func (j *JoinAverage) callback(msg middleware.Message, ack func(), nack func()) {
	if err := j.handleMessage([]byte(msg.Body)); err != nil {
		slog.Error("Handling message", "err", err)
		nack()
		return
	}
	ack()
}

func (j *JoinAverage) handleMessage(data []byte) error {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return err
	}
	if op != inner.OpPartialAverage {
		return inner.ErrUnexpectedOpcode
	}
	header, partial, sender, err := inner.DecodePartialAverage(data)
	if err != nil {
		return err
	}
	return j.handlePartialAverage(header, partial, sender)
}

// guarda el parcial de un accumulator; con los de todos manda el total a los above average filters
func (j *JoinAverage) handlePartialAverage(header inner.Header, partial inner.PartialAverage, sender int) error {
	state, ok := j.clients[header.ClientID]
	if !ok {
		state = &clientState{
			partials:     make([]inner.PartialAverage, j.accumulatorAmount),
			accumulators: barrier.New(j.accumulatorAmount),
		}
		j.clients[header.ClientID] = state
	}
	if state.accumulators.Finished() {
		return nil // el cliente ya cerro, parcial repetido o tardio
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
	state.partials = nil // ya no hace falta, queda solo la barrera

	average := inner.Average{Value: math.Inf(1)} // sin abstracts anteriores a 2021 ningun articulo lo supera
	if abstracts > 0 {
		average.Value = float64(words) / float64(abstracts)
	}
	slog.Info("Average ready", "client", header.ClientID, "average", average.Value, "abstracts", abstracts)

	body := inner.EncodeAverage(header, average)
	return j.mom.Publish(j.outputExchange, j.aboveAverageKeys, middleware.Message{Body: string(body)})
}
