package filter

import (
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"strings"
	"time"
	"tp-distribuidos/common/middleware"
	"tp-distribuidos/common/parquet_row"
	"tp-distribuidos/common/protocol/inner"
)

// condicion fecha q1 y q2
var cutoff = time.Date(2021, time.January, 1, 0, 0, 0, 0, time.UTC)

type FilterConfig struct {
	// filas que llegan del gateway; su key es FilterPrefix + FilterID
	InputGatewayExchange string
	FilterPrefix         string
	FilterID             int

	// resultado de Q1, directo al gateway
	OutputGatewayExchange string

	// Q345 al stopwords filter, keys: StopwordsPrefix + ID (para EOF recorriendo StopwordsAmount)
	OutputStopwordsExchange string
	StopwordsPrefix         string
	StopwordsAmount         int

	// Q2 al image downloader, keys: Q2Prefix + ID (para EOF recorriendo Q2Amount)
	OutputIDownloaderExchange string
	Q2Prefix                  string
	Q2Amount                  int

	// datos para conexion con rabbit
	MomHost string
	MomPort int
}

type Filter struct {
	mom                       middleware.MultiRabbitMiddleware
	filterID                  int // con el que firma los EOF que emite
	outputStopwordsExchange   string
	outputStopwordsKeys       []string // una clave de ruteo por replica de stopwords
	outputIDownloaderExchange string
	outputIDownloaderKeys     []string // una clave de ruteo por replica de image downloader
	outputGatewayExchange     string
	err                       error
}

func NewFilter(config FilterConfig) (*Filter, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	f := &Filter{
		filterID:                  config.FilterID,
		outputStopwordsExchange:   config.OutputStopwordsExchange,
		outputStopwordsKeys:       keys(config.StopwordsPrefix, config.StopwordsAmount),
		outputIDownloaderExchange: config.OutputIDownloaderExchange,
		outputIDownloaderKeys:     keys(config.Q2Prefix, config.Q2Amount),
		outputGatewayExchange:     config.OutputGatewayExchange,
	}
	mom, err := f.setUpRabbitCommunication(config)
	if err != nil {
		return nil, err
	}
	f.mom = mom
	return f, nil
}

func validateConfig(config FilterConfig) error {
	if config.OutputStopwordsExchange == "" || config.StopwordsPrefix == "" || config.StopwordsAmount < 1 {
		return errors.New("filter needs OUTPUT_STOPWORDS_EXCHANGE, STOPWORDS_PREFIX and STOPWORDS_AMOUNT")
	}
	if config.OutputIDownloaderExchange == "" || config.Q2Prefix == "" || config.Q2Amount < 1 {
		return errors.New("filter needs OUTPUT_IDOWNLOADER_EXCHANGE, IDOWNLOADER_PREFIX and IDOWNLOADER_AMOUNT")
	}
	return nil
}

func (f *Filter) setUpRabbitCommunication(config FilterConfig) (middleware.MultiRabbitMiddleware, error) {
	mom, err := middleware.CreateMultiRabbitMiddleware(middleware.ConnSettings{
		Hostname: config.MomHost,
		Port:     config.MomPort,
	})
	if err != nil {
		return nil, err
	}
	if err := mom.AddInputExchange(config.InputGatewayExchange, middleware.Direct, []string{fmt.Sprintf("%s_%d", config.FilterPrefix, config.FilterID)}, f.callback); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(config.OutputGatewayExchange, middleware.Direct, nil); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(config.OutputStopwordsExchange, middleware.Direct, f.outputStopwordsKeys); err != nil {
		mom.Close()
		return nil, err
	}
	if err := mom.AddOutputExchange(config.OutputIDownloaderExchange, middleware.Direct, f.outputIDownloaderKeys); err != nil {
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

func (f *Filter) Run() error {
	defer f.mom.Close()
	if err := f.mom.StartConsuming(); err != nil {
		return err
	}
	return f.err
}

func (f *Filter) Shutdown() {
	_ = f.mom.StopConsuming()
}

// un mensaje roto se descarta (nack), reintentarlo fallaria siempre. Si falla un publish el mensaje
// esta bien: se muere sin ackear y al volver rabbit lo reentrega
func (f *Filter) callback(msg middleware.Message, ack func(), nack func()) {
	if f.err != nil {
		return // ya fallo: no se ackea, al cerrar la conexion rabbit lo reentrega
	}
	data := []byte(msg.Body)
	op, err := inner.ReadOpcode(data)
	if err != nil {
		slog.Error("Reading opcode", "err", err)
		nack()
		return
	}

	switch op {
	case inner.OpRecord:
		header, record, decodeErr := inner.DecodeRecord(data)
		if decodeErr != nil {
			slog.Error("Decoding record", "err", decodeErr)
			nack()
			return
		}
		err = f.handleRecord(header, record)
	case inner.OpEndOfRecords:
		// el emisor no se usa, el filter no tiene barrera, reenvia el EOF al recibirlo
		header, _, decodeErr := inner.DecodeEndOfRecords(data)
		if decodeErr != nil {
			slog.Error("Decoding EOF", "err", decodeErr)
			nack()
			return
		}
		err = f.handleEndOfRecords(header)
	case inner.OpClientDisconnect:
		header, decodeErr := inner.DecodeClientDisconnect(data)
		if decodeErr != nil {
			slog.Error("Decoding disconnect", "err", decodeErr)
			nack()
			return
		}
		err = f.handleClientDisconnect(header)
	default:
		slog.Error("Unexpected opcode", "op", op)
		nack()
		return
	}
	if err != nil {
		f.fail(err)
		return
	}
	ack()
}

// fail deja de consumir sin ackear: el nodo muere y el monitor lo levanta. No tiene estado,
// asi que no hay nada que restaurar
func (f *Filter) fail(err error) {
	slog.Error("Stopping filter", "err", err)
	f.err = err
	_ = f.mom.StopConsuming()
}

func (f *Filter) handleRecord(header inner.Header, row inner.Record) error {
	if err := f.q1(header, row); err != nil {
		return err
	}
	if err := f.q2(header, row); err != nil {
		return err
	}
	return f.q345(header, row)
}

func (f *Filter) q1(header inner.Header, row inner.Record) error {
	if row.InLanguage != "en" {
		return nil
	}
	modified, err := parquet_row.ParseDate(row.DateModified)
	if err != nil {
		slog.Warn("Invalid date_modified", "client", header.ClientID, "url", row.URL, "err", err)
		return nil // la fila se descarta, no es un error del mensaje
	}
	if !modified.Before(cutoff) {
		return nil
	}

	result := inner.Q1Result{URL: row.URL, DateModified: row.DateModified}
	return f.send(header.GatewayID, inner.EncodeQ1Result(header, result))
}

func (f *Filter) q2(header inner.Header, row inner.Record) error {
	modified, err := parquet_row.ParseDate(row.DateModified)
	if err != nil || !modified.Before(cutoff) { // la fecha invalida ya la avisa q1
		return nil
	}
	if !hasBiography(row.SectionNames) {
		return nil
	}

	bio := inner.Biography{Name: row.Name, URL: row.URL, ImageURL: row.ImageURL}
	key := f.outputIDownloaderKeys[crc32.ChecksumIEEE([]byte(row.URL))%uint32(len(f.outputIDownloaderKeys))]
	return f.mom.Publish(f.outputIDownloaderExchange, []string{key}, middleware.Message{Body: string(inner.EncodeBiography(header, bio))})
}

func hasBiography(sectionNames []string) bool {
	for _, name := range sectionNames {
		name = strings.ToLower(name)
		if name == "biography" || name == "biographie" {
			return true
		}
	}
	return false
}

func (f *Filter) q345(header inner.Header, row inner.Record) error {
	if row.Abstract == "" {
		return nil // abstract nulo: no cuenta para Q3, Q4 ni Q5 (igual que el notebook)
	}
	abs := inner.Abstract{URL: row.URL, Lang: row.InLanguage, DateModified: row.DateModified, Text: row.Abstract}
	// la misma url va siempre a la misma replica
	key := f.outputStopwordsKeys[crc32.ChecksumIEEE([]byte(row.URL))%uint32(len(f.outputStopwordsKeys))]
	return f.mom.Publish(f.outputStopwordsExchange, []string{key}, middleware.Message{Body: string(inner.EncodeAbstract(header, abs))})
}

func (f *Filter) handleEndOfRecords(header inner.Header) error {
	slog.Info("Reenviando EOF", "client", header.ClientID, "filter", f.filterID)
	//manda EOF al gateway (flujo q1)
	if err := f.send(header.GatewayID, inner.EncodeEndOfResults(header, inner.Q1, f.filterID)); err != nil {
		return err
	}

	eof := inner.EncodeEndOfRecords(header, f.filterID)

	// manda EOF al image downloader (flujo q2)
	if err := f.mom.Publish(f.outputIDownloaderExchange, f.outputIDownloaderKeys, middleware.Message{Body: string(eof)}); err != nil {
		return err
	}

	// manda EOF al stopWords (flujo q345)
	return f.mom.Publish(f.outputStopwordsExchange, f.outputStopwordsKeys, middleware.Message{Body: string(eof)})
}

func (f *Filter) handleClientDisconnect(header inner.Header) error {
	slog.Info("Reenviando disconnect", "client", header.ClientID, "filter", f.filterID)
	disconnect := middleware.Message{Body: string(inner.EncodeClientDisconnect(header))}

	// al image downloader (flujo q2)
	if err := f.mom.Publish(f.outputIDownloaderExchange, f.outputIDownloaderKeys, disconnect); err != nil {
		return err
	}

	// al stopWords (flujo q345)
	return f.mom.Publish(f.outputStopwordsExchange, f.outputStopwordsKeys, disconnect)
}

func (f *Filter) send(gatewayID string, body []byte) error {
	return f.mom.Publish(f.outputGatewayExchange, []string{gatewayID}, middleware.Message{Body: string(body)})
}
