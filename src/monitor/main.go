package main

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"tp-distribuidos/common/bully"
	"tp-distribuidos/common/envconfig"
	"tp-distribuidos/common/healthcheck"
	"tp-distribuidos/common/logmsg"
	"tp-distribuidos/monitor/monitor"
)

func parsePeers(raw string) ([]bully.Peer, error) {
	var peers []bully.Peer
	for _, item := range strings.Split(raw, ",") {
		if item == "" {
			continue
		}
		id, host, ok := strings.Cut(item, ":")
		n, err := strconv.Atoi(id)
		if !ok || err != nil || host == "" {
			return nil, fmt.Errorf("MONITOR_PEERS invalido: %q", item)
		}
		peers = append(peers, bully.Peer{ID: n, Host: host})
	}
	return peers, nil
}

func loadConfig() (monitor.MonitorConfig, bully.BullyConfig, error) {
	var env envconfig.Reader
	interval := time.Duration(env.Int("HEALTHCHECK_INTERVAL_MS")) * time.Millisecond
	timeout := time.Duration(env.Int("HEALTHCHECK_TIMEOUT_MS")) * time.Millisecond
	maxMisses := env.Int("HEALTHCHECK_MAX_MISSES")

	config := monitor.MonitorConfig{
		Nodes:        strings.Split(env.String("MONITORED_NODES"), ","),
		Interval:     interval,
		Timeout:      timeout,
		MaxMisses:    maxMisses,
		RestartGrace: time.Duration(env.Int("RESTART_GRACE_MS")) * time.Millisecond,
		ProjectDir:   env.String("HOST_PROJECT_DIR"),
	}
	bullyConfig := bully.BullyConfig{
		ID:                 env.Int("MONITOR_ID"),
		Port:               env.Int("ELECTION_PORT"),
		Interval:           interval,
		Timeout:            timeout,
		MaxMisses:          maxMisses,
		ElectionTimeout:    time.Duration(env.Int("ELECTION_TIMEOUT_MS")) * time.Millisecond,
		CoordinatorTimeout: time.Duration(env.Int("COORDINATOR_TIMEOUT_MS")) * time.Millisecond,
	}
	if err := env.Err(); err != nil {
		return config, bullyConfig, err
	}
	peers, err := parsePeers(os.Getenv("MONITOR_PEERS"))
	bullyConfig.Peers = peers
	return config, bullyConfig, err
}

func run() int {
	config, bullyConfig, err := loadConfig()
	if err != nil {
		slog.Error(logmsg.LoadingConfig, "err", err)
		return 1
	}

	healthcheck.Start()

	m := monitor.NewMonitor(config)
	election, err := bully.New(bullyConfig, m.StartWatching, m.StopWatching)
	if err != nil {
		slog.Error("While creating bully", "err", err)
		return 1
	}

	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGTERM)
	go func() {
		<-sigterm
		slog.Info(logmsg.SigtermReceived)
		m.StopWatching()
		election.Shutdown()
	}()

	election.Run()
	m.StopWatching()
	return 0
}

func main() {
	os.Exit(run())
}
