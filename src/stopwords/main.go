package main

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tp-distribuidos/common/envconfig"
	"tp-distribuidos/common/healthcheck"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/stopwords/stopwords"
)

func loadConfig() (stopwords.StopwordsConfig, error) {
	var env envconfig.Reader
	config := stopwords.StopwordsConfig{
		InputFilterExchange: env.String("INPUT_FILTER_EXCHANGE"),
		StopwordsPrefix:     env.String("STOPWORDS_PREFIX"),
		StopwordsID:         env.Int("STOPWORDS_ID"),
		FilterAmount:        env.Int("FILTER_AMOUNT"),
		OutputJoinExchange:  env.String("OUTPUT_JOIN_EXCHANGE"),
		JoinPrefix:          env.String("JOIN_PREFIX"),
		JoinAmount:          env.Int("JOIN_AMOUNT"),

		OutputAccumulatorExchange: env.String("OUTPUT_ACCUMULATOR_EXCHANGE"),
		AccumulatorPrefix:         env.String("ACCUMULATOR_PREFIX"),
		AccumulatorAmount:         env.Int("ACCUMULATOR_AMOUNT"),

		OutputAboveAverageExchange: env.String("OUTPUT_ABOVE_AVERAGE_EXCHANGE"),
		AboveAveragePrefix:         env.String("ABOVE_AVERAGE_PREFIX"),
		AboveAverageAmount:         env.Int("ABOVE_AVERAGE_AMOUNT"),

		BatchBytes: env.Int("BATCH_BYTES"),

		MomHost: env.String("MOM_HOST"),
		MomPort: env.Int("MOM_PORT"),

		WalPath: env.String("WAL_PATH"),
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

	worker, err := stopwords.NewStopwordsFilter(config)
	if err != nil {
		slog.Error("While initializing stopwords", "err", err)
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
		slog.Error("Stopwords stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
