package main

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tp-distribuidos/common/envconfig"
	"tp-distribuidos/common/healthcheck"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/filter/filter"
)

func loadConfig() (filter.FilterConfig, error) {
	var env envconfig.Reader
	config := filter.FilterConfig{
		InputGatewayExchange:      env.String("INPUT_GATEWAY_EXCHANGE"),
		FilterPrefix:              env.String("FILTER_PREFIX"),
		FilterID:                  env.Int("FILTER_ID"),
		OutputStopwordsExchange:   env.String("OUTPUT_STOPWORDS_EXCHANGE"),
		StopwordsPrefix:           env.String("STOPWORDS_PREFIX"),
		StopwordsAmount:           env.Int("STOPWORDS_AMOUNT"),
		OutputIDownloaderExchange: env.String("OUTPUT_IDOWNLOADER_EXCHANGE"),
		Q2Prefix:                  env.String("IDOWNLOADER_PREFIX"),
		Q2Amount:                  env.Int("IDOWNLOADER_AMOUNT"),
		OutputGatewayExchange:     env.String("OUTPUT_GATEWAY_EXCHANGE"),
		BatchBytes:                env.Int("BATCH_BYTES"),
		MomHost:                   env.String("MOM_HOST"),
		MomPort:                   env.Int("MOM_PORT"),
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

	worker, err := filter.NewFilter(config)
	if err != nil {
		slog.Error("While initializing filter", "err", err)
		return 1
	}

	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGTERM)
	go func() {
		<-sigterm
		slog.Info(logmsg.SigtermReceived)
		worker.Shutdown()
	}()

	if err := worker.Run(); err != nil {
		slog.Error("Filter stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
