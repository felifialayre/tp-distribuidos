package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"tp-distribuidos/client/client"
	"tp-distribuidos/common/envconfig"
	"tp-distribuidos/common/logmsg"
)

const defaultBatchSize = 100

func loadConfig() (client.ClientConfig, error) {
	var env envconfig.Reader
	addresses := env.String("GATEWAY_ADDRESSES")
	config := client.ClientConfig{
		InputDir:  env.String("INPUT_DIR"),
		OutputDir: env.String("OUTPUT_DIR"),
		BatchSize: env.IntOr("BATCH_SIZE", defaultBatchSize),
	}
	if err := env.Err(); err != nil {
		return config, err
	}
	gateways, err := parseGatewayAddresses(addresses)
	if err != nil {
		return config, err
	}
	config.GatewayAddresses = gateways
	return config, nil
}

func parseGatewayAddresses(value string) ([]string, error) {
	var addresses []string
	for _, address := range strings.Split(value, ",") {
		address = strings.TrimSpace(address)
		if address == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(address); err != nil {
			return nil, fmt.Errorf("GATEWAY_ADDRESSES has an invalid address %q (expected host:port): %w", address, err)
		}
		addresses = append(addresses, address)
	}
	if len(addresses) == 0 {
		return nil, errors.New("GATEWAY_ADDRESSES environment variable is required (comma separated host:port list)")
	}
	return addresses, nil
}

func run() int {
	config, err := loadConfig()
	if err != nil {
		slog.Error(logmsg.LoadingConfig, "err", err)
		return 1
	}

	c, err := client.NewClient(config)
	if err != nil {
		slog.Error("While connecting to server", "err", err)
		return 1
	}

	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGTERM)
	go func() {
		<-sigterm
		slog.Info(logmsg.SigtermReceived)
		c.Shutdown()
	}()

	if err := c.Run(); err != nil {
		slog.Error("Client stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
