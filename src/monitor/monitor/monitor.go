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
	ProjectDir   string        // carpeta del proyecto en el host, para relanzar con docker compose (ver dockerRecreate)
}

// Monitor vigila y relanza los nodos, pero solo mientras es el lider (ver Bully):
// StartWatching se llama al ganar el liderazgo y StopWatching al perderlo
type Monitor struct {
	config MonitorConfig
	mutex  sync.Mutex
	stop   chan struct{} // se cierra para frenar al lider actual, nil si no esta vigilando
}

func NewMonitor(config MonitorConfig) *Monitor {
	return &Monitor{config: config}
}

// StartWatching vigila cada nodo en su propia goroutine. Si ya estaba vigilando no hace nada
func (m *Monitor) StartWatching() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.stop != nil {
		return
	}
	m.stop = make(chan struct{})
	slog.Info("Monitoring nodes", "nodes", m.config.Nodes)
	for _, node := range m.config.Nodes {
		go m.watch(node, m.stop)
	}
}

// StopWatching frena a todas las goroutines de vigilancia. Si no estaba vigilando no hace nada
func (m *Monitor) StopWatching() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.stop == nil {
		return
	}
	slog.Info("Stopped monitoring nodes")
	close(m.stop)
	m.stop = nil
}

func (m *Monitor) watch(node string, stop <-chan struct{}) {
	misses := 0
	for wait(m.config.Interval, stop) {
		if err := healthcheck.Ping(node, m.config.Timeout); err == nil {
			misses = 0
			continue
		}
		misses++
		if misses < m.config.MaxMisses {
			continue
		}

		slog.Warn("Node down, restarting", "node", node, "misses", misses)
		if err := dockerRecreate(node, m.config.ProjectDir); err != nil {
			slog.Error("Restarting node", "node", node, "err", err)
			continue // se vuelve a intentar en el proximo ping fallido
		}
		slog.Info("Node restarted", "node", node)
		misses = 0
		if !wait(m.config.RestartGrace, stop) {
			return
		}
	}
}

// wait espera d o hasta que stop se cierre, devuelve false si hay que cortar
func wait(d time.Duration, stop <-chan struct{}) bool {
	select {
	case <-stop:
		return false
	case <-time.After(d):
		return true
	}
}
