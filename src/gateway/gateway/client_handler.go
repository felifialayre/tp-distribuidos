package gateway

import (
	"fmt"
	"hash/crc32"
	"log/slog"
	"net"
	"time"

	"tp-distribuidos/common/barrier"
	"tp-distribuidos/common/dedup"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/parquet_row"
	"tp-distribuidos/common/protocol/external"
	"tp-distribuidos/common/protocol/inner"
	"tp-distribuidos/common/socket"
)

// cada cliente tiene un solo gateway, asi que el EOF que va a los filters siempre
// viene del mismo emisor (si un filter contara EOFs, su barrera seria de 1)
const singleGateway = 0

// Cuanto puede tardar una escritura de resultados al cliente antes de darla por perdida.
// Si el cliente muere de golpe (su contenedor se mata) no llega ni FIN ni RST, asi que el socket
// queda medio abierto y un Write se cuelga para siempre: y el que escribe es la goroutine que
// reparte los resultados de TODOS los clientes de este gateway. Con el deadline el Write falla,
// sendToClient cierra al cliente, y al cerrar la conexion el Read que estaba colgado en su
// clientHandler vuelve con error, run() devuelve false y sale el ClientDisconnect.
// Es generoso a proposito: un cliente vivo pero lento en leer no tiene que dar falso positivo
const clientWriteTimeout = 30 * time.Second

type clientHandler struct {
	clientID   string
	gatewayID  string
	conn       net.Conn
	protocol   *external.ExternalProtocol
	mom        middleware.MultiRabbitMiddleware
	exchange   string   // exchange al que se publican las filas
	filterKeys []string // una clave de ruteo por replica del filter
	// por consulta, que replicas ya mandaron su EndOfResults.
	barriers map[external.Query]*barrier.Barrier
	// por consulta, los resultados ya escritos, por Seq de la fila
	processedResults map[external.Query]*dedup.Set
	processedQ3      map[int]*dedup.Set
	processedQ4      *dedup.Set
	processedQ5      map[int]*dedup.Set

	// seq numera las filas de este cliente para que el pipeline pueda reconocer
	// mensajes repetidos.
	seq uint64

	// los resultados no se mandan de a uno, se juntan por consulta hasta llegar a
	// resultBatchSize bytes o hasta que termina la consulta (llegan todos sus EndOfResults)
	resultBatchSize int
	batches         map[external.Query]*external.ResultBuffer
}

func newClientHandler(clientID, gatewayID string, conn net.Conn, mom middleware.MultiRabbitMiddleware, exchange string, filterKeys []string, joinAmount, aboveAverageAmount, idownloaderAmount, sorterAmount, resultBatchSize int) *clientHandler {
	clientSocket := socket.New(conn)
	clientSocket.WriteTimeout = clientWriteTimeout
	return &clientHandler{
		clientID:   clientID,
		gatewayID:  gatewayID,
		conn:       conn,
		protocol:   external.NewExternalProtocol(clientSocket),
		mom:        mom,
		exchange:   exchange,
		filterKeys: filterKeys,
		barriers: map[external.Query]*barrier.Barrier{
			external.Q1: barrier.New(len(filterKeys)),
			external.Q2: barrier.New(idownloaderAmount),
			external.Q3: barrier.New(joinAmount),
			external.Q4: barrier.New(sorterAmount),
			external.Q5: barrier.New(aboveAverageAmount),
		},

		processedResults: map[external.Query]*dedup.Set{
			external.Q1: dedup.New(),
			external.Q2: dedup.New(),
		},

		processedQ3: make(map[int]*dedup.Set),
		processedQ4: dedup.New(),
		processedQ5: make(map[int]*dedup.Set),

		resultBatchSize: resultBatchSize,
		batches:         make(map[external.Query]*external.ResultBuffer),
	}
}

func (h *clientHandler) run() bool {
	for {
		msgType, err := h.protocol.ReadMsgType()
		if err != nil {
			slog.Warn("Client disconnected", "client", h.clientID, "err", err)
			return false
		}

		switch msgType {
		case external.Batch:
			err = h.handleBatch()
		case external.EndOfRecords:
			err = h.handleEndOfRecords()
			if err == nil {
				return true // el cliente termino de mandar
			}
		default:
			err = fmt.Errorf("unexpected message type %d", msgType)
		}
		if err != nil {
			slog.Error("Handling client", "client", h.clientID, "err", err)
			return false
		}
	}
}

func (h *clientHandler) handleBatch() error {
	rows, err := h.protocol.ReadBatch()
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := h.publishRecord(row); err != nil {
			return err
		}
	}
	return nil
}

func (h *clientHandler) handleEndOfRecords() error {
	slog.Info("End of records", "client", h.clientID)
	return h.publishEndOfRecords()
}

// un filter que se cayo antes de ackear vuelve a publicar la fila de Q1, y el Seq
// del record que la origino permite reconocerla
func (h *clientHandler) sendQ1Result(seq uint64, url, dateModified string) error {
	processed := h.processedResults[external.Q1]
	if processed.Seen(seq) {
		slog.Info("Resultado duplicado descartado", "client", h.clientID, "query", external.Q1, "seq", seq, "url", url)
		return nil
	}
	if err := h.addResult(external.Q1, external.Q1Row(url, dateModified)); err != nil {
		return err
	}
	processed.Mark(seq)
	return nil
}

func (h *clientHandler) sendQ2Result(seq uint64, result inner.Q2Result) error {
	processed := h.processedResults[external.Q2]
	if processed.Seen(seq) {
		slog.Info("Resultado duplicado descartado", "client", h.clientID, "query", external.Q2, "seq", seq, "url", result.URL)
		return nil
	}
	if err := h.addResult(external.Q2, external.Q2Row(result.Name, result.URL, result.ImageBytes)); err != nil {
		return err
	}
	processed.Mark(seq)
	return nil
}

// un join que se cayo antes de ackear vuelve a publicar sus palabras, y el Seq de la fila
// que las completo mas el id del join permiten reconocerlas
func (h *clientHandler) sendQ3Result(sender int, seq uint64, words []string) error {
	processed := h.q3Processed(sender)
	if processed.Seen(seq) {
		slog.Info("Resultado duplicado descartado", "client", h.clientID, "query", external.Q3, "join", sender, "seq", seq, "palabras", len(words))
		return nil
	}
	for _, word := range words {
		if err := h.addResult(external.Q3, external.Q3Row(word)); err != nil {
			return err
		}
	}
	processed.Mark(seq)
	return nil
}

// q3Processed devuelve los resultados ya escritos de esa replica del join, si no existe lo crea
func (h *clientHandler) q3Processed(sender int) *dedup.Set {
	processed, ok := h.processedQ3[sender]
	if !ok {
		processed = dedup.New()
		h.processedQ3[sender] = processed
	}
	return processed
}

func (h *clientHandler) sendQ4Result(sender int, top []inner.WordCount) error {
	if h.processedQ4.Seen(uint64(sender)) {
		slog.Info("Resultado duplicado descartado", "client", h.clientID, "query", external.Q4, "sorter", sender, "palabras", len(top))
		return nil
	}
	for _, wc := range top {
		if err := h.addResult(external.Q4, external.Q4Row(wc.Word, wc.Count)); err != nil {
			return err
		}
	}
	h.processedQ4.Mark(uint64(sender))
	return nil
}

func (h *clientHandler) sendQ5Result(sender, chunk int, articles []inner.Q5Article) error {
	processed := h.q5Processed(sender)
	if processed.Seen(uint64(chunk)) {
		slog.Info("Resultado duplicado descartado", "client", h.clientID, "query", external.Q5, "aboveAverage", sender, "chunk", chunk, "articulos", len(articles))
		return nil
	}
	for _, article := range articles {
		if err := h.addResult(external.Q5, external.Q5Row(article.URL, article.Count)); err != nil {
			return err
		}
	}
	processed.Mark(uint64(chunk))
	return nil
}

// q5Processed devuelve los chunks ya escritos de esa replica del above_average, si no existe lo crea
func (h *clientHandler) q5Processed(sender int) *dedup.Set {
	processed, ok := h.processedQ5[sender]
	if !ok {
		processed = dedup.New()
		h.processedQ5[sender] = processed
	}
	return processed
}

// addResult agrega una fila al batch de su consulta. El batch sale cuando llega a
// resultBatchSize bytes, si la fila no entra en lo que queda, sale antes de agregarla,
// asi un batch no pasa el tamano salvo que una sola fila ya lo pase.
func (h *clientHandler) addResult(query external.Query, fields []string) error {
	if replicas, ok := h.barriers[query]; ok && replicas.Finished() {
		slog.Warn("Descartado por cliente cerrado", "client", h.clientID, "tipo", "resultado", "query", query)
		return nil // la consulta ya cerro, resultado repetido o tardio
	}

	batch, ok := h.batches[query]
	if !ok {
		batch = external.NewResultBuffer(query)
		h.batches[query] = batch
	}

	if batch.Len() > 0 && batch.Size()+external.RowSize(fields) > h.resultBatchSize {
		if err := h.flush(query); err != nil {
			return err
		}
	}
	if err := batch.Add(fields); err != nil {
		return err
	}

	return nil
}

// flush manda lo que haya juntado de la consulta, si hay algo
func (h *clientHandler) flush(query external.Query) error {
	batch, ok := h.batches[query]
	if !ok || batch.Len() == 0 {
		return nil
	}
	if err := h.protocol.WriteResultBatch(batch); err != nil {
		return err
	}
	batch.Reset()
	return nil
}

func (h *clientHandler) sendEndOfResults(query external.Query, sender int) error {
	replicas, ok := h.barriers[query]
	if !ok {
		return fmt.Errorf("unexpected query %d", query)
	}
	if replicas.Finished() {
		return nil // la consulta ya cerro, EndOfResults repetido o tardio
	}
	replicas.Add(sender)
	if !replicas.TryFinish() {
		return nil // faltan replicas por terminar esta consulta
	}

	// lo que quedo juntando sale antes del EndOfResults, el cliente recibe todas las filas y despues el fin
	if err := h.flush(query); err != nil {
		return err
	}

	delete(h.batches, query)
	return h.protocol.WriteEndOfResults(query)
}

func (h *clientHandler) complete() bool {
	for _, replicas := range h.barriers {
		if !replicas.Finished() {
			return false
		}
	}
	return true
}

func (h *clientHandler) publishRecord(row *parquet_row.ParquetRow) error {
	body := inner.EncodeRecord(h.recordHeader(), inner.Record{
		Name:         row.Name,
		URL:          row.URL,
		InLanguage:   row.InLanguage.Identifier,
		DateCreated:  row.DateCreated,
		DateModified: row.DateModified,
		SectionNames: row.SectionNames(),
		ImageURL:     row.Image.ContentURL,
		Abstract:     row.Abstract,
	})
	// la misma url va siempre a la misma replica
	key := h.filterKeys[crc32.ChecksumIEEE([]byte(row.URL))%uint32(len(h.filterKeys))]
	return h.mom.Publish(h.exchange, []string{key}, middleware.Message{Body: string(body)})
}

func (h *clientHandler) publishEndOfRecords() error {
	eof := inner.EncodeEndOfRecords(h.header(), singleGateway)
	return h.mom.Publish(h.exchange, h.filterKeys, middleware.Message{Body: string(eof)}) // a todas las replicas
}

func (h *clientHandler) publishClientDisconnect() error {
	disconnect := inner.EncodeClientDisconnect(h.header())
	return h.mom.Publish(h.exchange, h.filterKeys, middleware.Message{Body: string(disconnect)}) // a todas las replicas
}

func (h *clientHandler) header() inner.Header {
	return inner.Header{ClientID: h.clientID, GatewayID: h.gatewayID}
}

// recordHeader devuelve el header de una fila asignadole su seq number (solo acá se asigna)
func (h *clientHandler) recordHeader() inner.Header {
	h.seq++
	header := h.header()
	header.Seq = h.seq
	return header
}
