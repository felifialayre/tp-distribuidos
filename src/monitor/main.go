package main

import (
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"tp-distribuidos/common/envconfig"
	"tp-distribuidos/monitor/monitor"
)

func loadConfig() (monitor.MonitorConfig, error) {
	var env envconfig.Reader
	config := monitor.MonitorConfig{
		Nodes:        strings.Split(env.String("MONITORED_NODES"), ","),
		Interval:     time.Duration(env.Int("HEALTHCHECK_INTERVAL_MS")) * time.Millisecond,
		Timeout:      time.Duration(env.Int("HEALTHCHECK_TIMEOUT_MS")) * time.Millisecond,
		MaxMisses:    env.Int("HEALTHCHECK_MAX_MISSES"),
		RestartGrace: time.Duration(env.Int("RESTART_GRACE_MS")) * time.Millisecond,
	}
	return config, env.Err()
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	m := monitor.NewMonitor(config)

	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGTERM)
	go func() {
		<-sigterm
		slog.Info("SIGTERM recibido, cerrando")
		m.Shutdown()
	}()

	m.Run()
	return 0
}

func main() {
	os.Exit(run())
}
