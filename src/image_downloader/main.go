package main

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tp-distribuidos/common/envconfig"
	"tp-distribuidos/common/healthcheck"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/image_downloader/image_downloader"
)

func loadConfig() (image_downloader.ImageDownloaderConfig, error) {
	var env envconfig.Reader
	config := image_downloader.ImageDownloaderConfig{
		InputFilterExchange:   env.String("INPUT_FILTER_EXCHANGE"),
		IDownloaderPrefix:     env.String("IDOWNLOADER_PREFIX"),
		IDownloaderID:         env.Int("IDOWNLOADER_ID"),
		FilterAmount:          env.Int("FILTER_AMOUNT"),
		Workers:               env.Int("IDOWNLOADER_WORKERS"),
		OutputGatewayExchange: env.String("OUTPUT_GATEWAY_EXCHANGE"),
		MomHost:               env.String("MOM_HOST"),
		MomPort:               env.Int("MOM_PORT"),
		UserAgent:             env.String("USER_AGENT"),
		HTTPTimeoutSeconds:    env.Int("HTTP_TIMEOUT_SECONDS"),
		MaxRetries:            env.Int("HTTP_MAX_RETRIES"),
		MaxDownloadMbps:       env.Int("MAX_DOWNLOAD_MBPS"),
		WalPath:               env.String("WAL_PATH"),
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

	worker, err := image_downloader.NewImageDownloader(config)
	if err != nil {
		slog.Error("While initializing image downloader", "err", err)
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
		slog.Error("Image downloader stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
