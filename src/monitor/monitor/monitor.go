package monitor

import (
	"log/slog"
	"sync"
	"time"

	"tp-distribuidos/common/healthcheck"
)

type MonitorConfig struct {
	Nodes        []string      // contenedores a vigilar, el nombre del contenedor es tambien su hostname
	Interval     time.Duration // cada cuanto se le hace ping a cada nodo
	Timeout      time.Duration // cuanto se espera el pong
	MaxMisses    int           // pings seguidos sin contestar para darlo por caido
	RestartGrace time.Duration // despues de relanzar se espera esto antes de volver a pingear (lo que tarda en arrancar)
}

type Monitor struct {
	config MonitorConfig
	done   chan struct{}
	wg     sync.WaitGroup
}

func NewMonitor(config MonitorConfig) *Monitor {
	return &Monitor{
		config: config,
		done:   make(chan struct{}),
	}
}

// Run vigila cada nodo en su propia goroutine
func (m *Monitor) Run() {
	slog.Info("Monitoring nodes", "nodes", m.config.Nodes)
	for _, node := range m.config.Nodes {
		m.wg.Add(1)
		go m.watch(node)
	}
	m.wg.Wait()
}

func (m *Monitor) Shutdown() {
	close(m.done)
}

func (m *Monitor) watch(node string) {
	defer m.wg.Done()
	misses := 0
	for m.wait(m.config.Interval) {
		if err := healthcheck.Ping(node, m.config.Timeout); err == nil {
			misses = 0
			continue
		}
		misses++
		if misses < m.config.MaxMisses {
			continue
		}

		slog.Warn("Node down, restarting", "node", node, "misses", misses)
		if err := dockerStart(node); err != nil {
			slog.Error("Restarting node", "node", node, "err", err)
			continue // se vuelve a intentar en el proximo ping fallido
		}
		slog.Info("Node restarted", "node", node)
		misses = 0
		if !m.wait(m.config.RestartGrace) {
			return
		}
	}
}

// wait espera d o hasta Shutdown, devuelve false si hay que cortar
func (m *Monitor) wait(d time.Duration) bool {
	select {
	case <-m.done:
		return false
	case <-time.After(d):
		return true
	}
}
