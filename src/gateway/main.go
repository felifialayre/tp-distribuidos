package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"tp-distribuidos/common/healthcheck"
	"tp-distribuidos/common/protocol/external"
	"tp-distribuidos/gateway/gateway"
)

// tamano a partir del cual el gateway manda un batch de resultados al cliente
const _DEFAULT_RESULT_BATCH_SIZE = 1024 * 1024

func loadConfig() (gateway.GatewayConfig, error) {
	gatewayID := os.Getenv("GATEWAY_ID")
	if gatewayID == "" {
		return gateway.GatewayConfig{}, errors.New("GATEWAY_ID environment variable is required")
	}

	serverPort, err := strconv.Atoi(os.Getenv("SERVER_PORT"))
	if err != nil {
		return gateway.GatewayConfig{}, errors.New("SERVER_PORT environment variable is required")
	}

	filterExchange := os.Getenv("OUTPUT_FILTER_EXCHANGE")
	if filterExchange == "" {
		return gateway.GatewayConfig{}, errors.New("OUTPUT_FILTER_EXCHANGE environment variable is required")
	}

	filterPrefix := os.Getenv("FILTER_PREFIX")
	if filterPrefix == "" {
		return gateway.GatewayConfig{}, errors.New("FILTER_PREFIX environment variable is required")
	}

	filterAmount, err := strconv.Atoi(os.Getenv("FILTER_AMOUNT"))
	if err != nil || filterAmount < 1 {
		return gateway.GatewayConfig{}, errors.New("FILTER_AMOUNT environment variable is required and must be a positive number")
	}

	joinAmount, err := strconv.Atoi(os.Getenv("JOIN_AMOUNT"))
	if err != nil || joinAmount < 1 {
		return gateway.GatewayConfig{}, errors.New("JOIN_AMOUNT environment variable is required and must be a positive number")
	}

	aboveAverageAmount, err := strconv.Atoi(os.Getenv("ABOVE_AVERAGE_AMOUNT"))
	if err != nil || aboveAverageAmount < 1 {
		return gateway.GatewayConfig{}, errors.New("ABOVE_AVERAGE_AMOUNT environment variable is required and must be a positive number")
	}

	idownloaderAmount, err := strconv.Atoi(os.Getenv("IDOWNLOADER_AMOUNT"))
	if err != nil || idownloaderAmount < 1 {
		return gateway.GatewayConfig{}, errors.New("IDOWNLOADER_AMOUNT environment variable is required and must be a positive number")
	}

	sorterAmount, err := strconv.Atoi(os.Getenv("SORTER_AMOUNT"))
	if err != nil || sorterAmount < 1 {
		return gateway.GatewayConfig{}, errors.New("SORTER_AMOUNT environment variable is required and must be a positive number")
	}

	resultBatchSize := _DEFAULT_RESULT_BATCH_SIZE
	if value := os.Getenv("RESULT_BATCH_SIZE"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 || n > external.MaxResultBatchSize {
			return gateway.GatewayConfig{}, fmt.Errorf("RESULT_BATCH_SIZE must be a number of bytes between 1 and %d", external.MaxResultBatchSize)
		}
		resultBatchSize = n
	}

	resultsExchange := os.Getenv("INPUT_RESULTS_EXCHANGE")
	if resultsExchange == "" {
		return gateway.GatewayConfig{}, errors.New("INPUT_RESULTS_EXCHANGE environment variable is required")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return gateway.GatewayConfig{}, errors.New("MOM_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return gateway.GatewayConfig{}, errors.New("MOM_HOST environment variable is required")
	}

	return gateway.GatewayConfig{
		GatewayID:          gatewayID,
		ServerPort:         serverPort,
		FilterExchange:     filterExchange,
		FilterPrefix:       filterPrefix,
		FilterAmount:       filterAmount,
		JoinAmount:         joinAmount,
		AboveAverageAmount: aboveAverageAmount,
		IDownloaderAmount:  idownloaderAmount,
		SorterAmount:       sorterAmount,
		ResultBatchSize:    resultBatchSize,
		ResultsExchange:    resultsExchange,
		MomHost:            momHost,
		MomPort:            momPort,
	}, nil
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
