package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tp-distribuidos/common/envconfig"
	"tp-distribuidos/common/healthcheck"
	"tp-distribuidos/common/protocol/external"
	"tp-distribuidos/gateway/gateway"
)

// tamano a partir del cual el gateway manda un batch de resultados al cliente
const _DEFAULT_RESULT_BATCH_SIZE = 1024 * 1024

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
		ResultBatchSize:    env.IntOr("RESULT_BATCH_SIZE", _DEFAULT_RESULT_BATCH_SIZE),
		RecordBatchBytes:   env.Int("RECORD_BATCH_BYTES"),
		ResultsExchange:    env.String("INPUT_RESULTS_EXCHANGE"),
		MomHost:            env.String("MOM_HOST"),
		MomPort:            env.Int("MOM_PORT"),
	}
	if err := env.Err(); err != nil {
		return config, err
	}
	if config.FilterAmount < 1 || config.JoinAmount < 1 || config.AboveAverageAmount < 1 || config.IDownloaderAmount < 1 || config.SorterAmount < 1 {
		return config, errors.New("FILTER_AMOUNT, JOIN_AMOUNT, ABOVE_AVERAGE_AMOUNT, IDOWNLOADER_AMOUNT and SORTER_AMOUNT must be positive numbers")
	}
	if config.ResultBatchSize < 1 || config.ResultBatchSize > external.MaxResultBatchSize {
		return config, fmt.Errorf("RESULT_BATCH_SIZE must be a number of bytes between 1 and %d", external.MaxResultBatchSize)
	}
	if config.RecordBatchBytes < 1 {
		return config, errors.New("RECORD_BATCH_BYTES must be a positive number of bytes")
	}
	return config, nil
}

func run() int {
	healthcheck.Start()

	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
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
		slog.Info("SIGTERM recibido, cerrando")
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
