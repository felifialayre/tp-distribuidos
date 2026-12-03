package main

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tp-distribuidos/common/envconfig"
	"tp-distribuidos/common/healthcheck"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/join/join"
)

func loadConfig() (join.JoinConfig, error) {
	var env envconfig.Reader
	config := join.JoinConfig{
		InputStopwordsExchange: env.String("INPUT_STOPWORDS_EXCHANGE"),
		JoinPrefix:             env.String("JOIN_PREFIX"),
		JoinID:                 env.Int("JOIN_ID"),
		StopwordsAmount:        env.Int("STOPWORDS_AMOUNT"),
		OutputGatewayExchange:  env.String("OUTPUT_GATEWAY_EXCHANGE"),
		BatchBytes:             env.Int("BATCH_BYTES"),
		MomHost:                env.String("MOM_HOST"),
		MomPort:                env.Int("MOM_PORT"),
		WalPath:                env.String("WAL_PATH"),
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

	worker, err := join.NewJoin(config)
	if err != nil {
		slog.Error("While initializing join", "err", err)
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
		slog.Error("Join stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
