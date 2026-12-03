package main

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tp-distribuidos/common/envconfig"
	"tp-distribuidos/common/healthcheck"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/common/units"
	"tp-distribuidos/gateway/gateway"
)

// tamano a partir del cual el gateway manda un batch de resultados al cliente
const defaultResultBatchSize = units.MiB

func loadConfig() (gateway.GatewayConfig, error) {
	var env envconfig.Reader
	config := gateway.GatewayConfig{
		GatewayID:          env.String("GATEWAY_ID"),
		ServerPort:         env.Int("SERVER_PORT"),
		FilterExchange:     env.String("OUTPUT_FILTER_EXCHANGE"),
		FilterPrefix:       env.String("FILTER_PREFIX"),
		FilterAmount:       env.Int("FILTER_AMOUNT"),
		JoinAmount:         env.Int("JOIN_AMOUNT"),
		AboveAverageAmount: env.Int("ABOVE_AVERAGE_AMOUNT"),
		IDownloaderAmount:  env.Int("IDOWNLOADER_AMOUNT"),
		SorterAmount:       env.Int("SORTER_AMOUNT"),
		ResultBatchSize:    env.IntOr("RESULT_BATCH_SIZE", defaultResultBatchSize),
		RecordBatchBytes:   env.Int("RECORD_BATCH_BYTES"),
		ResultsExchange:    env.String("INPUT_RESULTS_EXCHANGE"),
		MomHost:            env.String("MOM_HOST"),
		MomPort:            env.Int("MOM_PORT"),
	}
	return config, env.Err()
}

func run() int {
	healthcheck.Start()

	config, err := loadConfig()
	if err != nil {
		slog.Error(logmsg.LoadingConfig, "err", err)
		return 1
	}

	server, err := gateway.NewGateway(config)
	if err != nil {
		slog.Error("While initializing gateway", "err", err)
		return 1
	}

	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGTERM)
	go func() {
		<-sigterm
		slog.Info(logmsg.SigtermReceived)
		server.Shutdown()
	}()

	if err := server.Run(); err != nil {
		slog.Error("Gateway stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
