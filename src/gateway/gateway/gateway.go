package gateway

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/google/uuid"

	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/protocol/external"
	"tp-distribuidos/common/protocol/inner"
)

const (
	keepAliveIdle     = 15 * time.Second
	keepAliveInterval = 5 * time.Second
	keepAliveCount    = 3
)

type GatewayConfig struct {
	GatewayID          string
	ServerPort         int
	FilterExchange     string
	FilterPrefix       string
	FilterAmount       int
	JoinAmount         int
	AboveAverageAmount int
	IDownloaderAmount  int
	SorterAmount       int
	ResultBatchSize    int // bytes; tamano a partir del cual se manda un batch de resultados al cliente
	RecordBatchBytes   int // bytes; tamano a partir del cual se manda un batch de filas a los filters
	ResultsExchange    string
	MomHost            string
	MomPort            int
}

type Gateway struct {
	config     GatewayConfig
	listener   net.Listener
	mom        middleware.MultiRabbitMiddleware
	clients    map[string]*clientHandler
	filterKeys []string
	mutex      sync.Mutex
	closing    bool
	wg         sync.WaitGroup
}

func NewGateway(config GatewayConfig) (*Gateway, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", config.ServerPort))
	if err != nil {
		return nil, err
	}
	middlewareSettings := middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
		// publica una vez por fila y esperar cada confirmacion es muy lento. El gateway no tolera caidas
		SkipConfirms: true,
	}
	mom, err := middleware.CreateMultiRabbitMiddleware(middlewareSettings)
	if err != nil {
		listener.Close()
		return nil, err
	}

	g := &Gateway{config: config,
		listener: listener,
		mom:      mom,
		clients:  make(map[string]*clientHandler),
		closing:  false,
	}
	g.filterKeys = make([]string, config.FilterAmount)
	for i := range g.filterKeys {
		g.filterKeys[i] = fmt.Sprintf("%s_%d", config.FilterPrefix, i)
	}

	if err := mom.AddOutputExchange(config.FilterExchange, middleware.Direct, g.filterKeys); err != nil {
		mom.Close()
		listener.Close()
		return nil, err
	}
	if err := mom.AddInputExchange(config.ResultsExchange, middleware.Direct, []string{config.GatewayID}, g.callback); err != nil {
		mom.Close()
		listener.Close()
		return nil, err
	}
	return g, nil
}

func validateConfig(config GatewayConfig) error {
	if config.FilterAmount < 1 || config.JoinAmount < 1 || config.AboveAverageAmount < 1 || config.IDownloaderAmount < 1 || config.SorterAmount < 1 {
		return errors.New("FILTER_AMOUNT, JOIN_AMOUNT, ABOVE_AVERAGE_AMOUNT, IDOWNLOADER_AMOUNT and SORTER_AMOUNT must be positive numbers")
	}
	if config.ResultBatchSize < 1 || config.ResultBatchSize > external.MaxResultBatchSize {
		return fmt.Errorf("RESULT_BATCH_SIZE must be a number of bytes between 1 and %d", external.MaxResultBatchSize)
	}
	if config.RecordBatchBytes < 1 {
		return errors.New("RECORD_BATCH_BYTES must be a positive number of bytes")
	}
	return nil
}

func (g *Gateway) Run() error {
	defer g.mom.Close()
	go g.consumeResults()

	for {
		conn, err := g.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				break // cerro el listener
			}
			g.Shutdown()
			g.wg.Wait()
			return err
		}

		client, ok := g.addClient(conn)
		if !ok {
			_ = conn.Close()
			continue
		}
		g.wg.Add(1)
		go g.handleClient(client)
	}
	g.wg.Wait()
	return nil
}

func (g *Gateway) consumeResults() {
	if err := g.mom.StartConsuming(); err != nil {
		slog.Error("Consuming results", "err", err)
		g.Shutdown()
	}
}

func (g *Gateway) Shutdown() {
	g.listener.Close()

	g.mutex.Lock()
	g.closing = true
	for _, client := range g.clients {
		client.conn.Close()
	}
	g.mutex.Unlock()

	_ = g.mom.StopConsuming()
}

func (g *Gateway) addClient(conn net.Conn) (*clientHandler, bool) {
	g.mutex.Lock()
	defer g.mutex.Unlock()

	if g.closing {
		return nil, false
	}
	enableKeepAlive(conn)
	client := newClientHandler(
		uuid.NewString(),
		g.config.GatewayID,
		conn,
		g.mom,
		g.config.FilterExchange,
		g.filterKeys,
		g.config.JoinAmount,
		g.config.AboveAverageAmount,
		g.config.IDownloaderAmount,
		g.config.SorterAmount,
		g.config.ResultBatchSize,
		g.config.RecordBatchBytes,
	)
	g.clients[client.clientID] = client
	return client, true
}

func enableKeepAlive(conn net.Conn) {
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	config := net.KeepAliveConfig{
		Enable:   true,
		Idle:     keepAliveIdle,
		Interval: keepAliveInterval,
		Count:    keepAliveCount,
	}
	if err := tcpConn.SetKeepAliveConfig(config); err != nil {
		slog.Warn("Could not set client keep alive", "err", err)
	}
}

func (g *Gateway) getClient(clientID string) *clientHandler {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	return g.clients[clientID]
}

func (g *Gateway) removeClient(clientID string) {
	g.mutex.Lock()
	delete(g.clients, clientID)
	g.mutex.Unlock()
}

// corre la sesion del cliente
func (g *Gateway) handleClient(client *clientHandler) {
	defer g.wg.Done()
	if !client.run() {
		g.closeClient(client)
		g.notifyDisconnect(client)
	}
}

func (g *Gateway) notifyDisconnect(client *clientHandler) {
	if g.isClosing() {
		return
	}
	if err := client.publishClientDisconnect(); err != nil && !g.isClosing() {
		slog.Error("Notifying client disconnect", "client", client.clientID, "err", err)
	}
}

func (g *Gateway) isClosing() bool {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	return g.closing
}

func (g *Gateway) closeClient(client *clientHandler) {
	client.conn.Close()
	g.removeClient(client.clientID)
}

func (g *Gateway) callback(msg middleware.Message, ack func(), nack func()) {
	if err := g.dispatchResult([]byte(msg.Body)); err != nil {
		slog.Error("Handling result", "err", err)
		nack()
		return
	}
	ack()
}

func (g *Gateway) dispatchResult(data []byte) error {
	op, err := inner.ReadOpcode(data)
	if err != nil {
		return err
	}

	switch op {
	case inner.OpQ1Results:
		return g.handleQ1Results(data)
	case inner.OpQ2Result:
		return g.handleQ2Result(data)
	case inner.OpQ3Results:
		return g.handleQ3Results(data)
	case inner.OpQ4Result:
		return g.handleQ4Result(data)
	case inner.OpQ5Result:
		return g.handleQ5Result(data)
	case inner.OpEndOfResults:
		return g.handleEndOfResults(data)
	default:
		return inner.ErrUnexpectedOpcode
	}
}

func (g *Gateway) handleQ1Results(data []byte) error {
	results, err := inner.DecodeQ1Results(data)
	if err != nil {
		return err
	}
	// viene un batch de resultados, pueden ser de distintos clientes
	for _, res := range results {
		g.sendToClient(res.Header.ClientID, func(client *clientHandler) error {
			return client.sendQ1Result(res.Header.Seq, res.Result.URL, res.Result.DateModified)
		})
	}
	return nil
}

func (g *Gateway) handleQ2Result(data []byte) error {
	header, result, err := inner.DecodeQ2Result(data)
	if err != nil {
		return err
	}
	g.sendToClient(header.ClientID, func(client *clientHandler) error {
		return client.sendQ2Result(header.Seq, result)
	})
	return nil
}

func (g *Gateway) handleQ3Results(data []byte) error {
	results, sender, err := inner.DecodeQ3Results(data)
	if err != nil {
		return err
	}
	// viene un batch de resultados, pueden ser de distintos clientes
	for _, res := range results {
		g.sendToClient(res.Header.ClientID, func(client *clientHandler) error {
			return client.sendQ3Result(sender, res.Header.Seq, res.Result.Words)
		})
	}
	return nil
}

func (g *Gateway) handleQ4Result(data []byte) error {
	msg, err := inner.DecodeQ4Result(data)
	if err != nil {
		return err
	}
	g.sendToClient(msg.Header.ClientID, func(client *clientHandler) error {
		return client.sendQ4Result(msg.Sender, msg.Counts)
	})
	return nil
}

func (g *Gateway) handleQ5Result(data []byte) error {
	msg, err := inner.DecodeQ5Result(data)
	if err != nil {
		return err
	}
	g.sendToClient(msg.Header.ClientID, func(client *clientHandler) error {
		return client.sendQ5Result(msg.Sender, msg.Chunk, msg.Articles)
	})
	return nil
}

func (g *Gateway) handleEndOfResults(data []byte) error {
	msg, err := inner.DecodeEndOfResults(data)
	if err != nil {
		return err
	}
	query, err := toExternalQuery(msg.Query)
	if err != nil {
		return err
	}
	g.sendToClient(msg.Header.ClientID, func(client *clientHandler) error {
		return client.sendEndOfResults(query, msg.Sender)
	})
	return nil
}

func (g *Gateway) sendToClient(clientID string, send func(*clientHandler) error) {
	client := g.getClient(clientID)
	if client == nil {
		return
	}
	if err := send(client); err != nil {
		slog.Warn("Sending result to client", "client", clientID, "err", err)
		g.closeClient(client)
		return
	}
	if client.complete() {
		g.closeClient(client)
	}
}

func toExternalQuery(q inner.Query) (external.Query, error) {
	switch q {
	case inner.Q1:
		return external.Q1, nil
	case inner.Q2:
		return external.Q2, nil
	case inner.Q3:
		return external.Q3, nil
	case inner.Q4:
		return external.Q4, nil
	case inner.Q5:
		return external.Q5, nil
	default:
		return 0, fmt.Errorf("unknown query %d", q)
	}
}
