package bully

import (
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"tp-distribuidos/common/healthcheck"
)

// Msgs por UDP como TIPO | ID del que manda
const (
	msgElection    = "ELECTION"
	msgAnswer      = "ANSWER"
	msgCoordinator = "COORDINATOR"
)

const network = "udp"

// tamaño del buffer donde se lee cada mensaje. Los mensajes son cortos ("COORDINATOR 12"); si llegara
// uno mas largo se trunca y no se entiende, asi que se descarta
const maxMessageSize = 64

type Peer struct {
	ID   int
	Host string
}

// La config de bully tiene, su ID, los otros monitores, puerto de la eleccion, variables para vigilar
// el estado del lider, tiempo de espera de ANSWER dsps de ELECTION y tiempo de espera de COORDINATOR
// dsps de recibir un ANSWER
type BullyConfig struct {
	ID    int
	Peers []Peer
	Port  int

	Interval  time.Duration
	Timeout   time.Duration
	MaxMisses int

	ElectionTimeout    time.Duration
	CoordinatorTimeout time.Duration
}

type Bully struct {
	config   BullyConfig
	conn     net.PacketConn
	onLead   func()
	onFollow func()
	done     chan struct{}

	mutex     sync.Mutex
	leader    int
	hasLeader bool
	electing  bool

	answers      chan struct{}
	coordinators chan struct{}
}

func New(config BullyConfig, onLead, onFollow func()) (*Bully, error) {
	conn, err := net.ListenPacket(network, fmt.Sprintf(":%d", config.Port))
	if err != nil {
		return nil, err
	}
	return &Bully{
		config:       config,
		conn:         conn,
		onLead:       onLead,
		onFollow:     onFollow,
		done:         make(chan struct{}),
		answers:      make(chan struct{}, 1),
		coordinators: make(chan struct{}, 1),
	}, nil
}

// Bloquea hasta shutdown, se lanzan dos rutinas una escucha y la otra hace una eleccion (gana qn
// tenga mayor id)
func (b *Bully) Run() {
	go b.listen()
	go b.election()

	misses := 0
	for b.wait(b.config.Interval) {
		leader, ok := b.currentLeader()
		if !ok || leader == b.config.ID {
			misses = 0
			continue
		}
		if err := healthcheck.Ping(b.hostOf(leader), b.config.Timeout); err == nil {
			misses = 0
			continue
		}
		misses++
		if misses < b.config.MaxMisses {
			continue
		}
		slog.Warn("Leader down, starting election", "leader", leader)
		misses = 0
		go b.election()
	}
}

func (b *Bully) Shutdown() {
	close(b.done)
	b.conn.Close()
}

func (b *Bully) election() {
	b.mutex.Lock()
	if b.electing {
		b.mutex.Unlock()
		return
	}
	b.electing = true
	b.mutex.Unlock()
	defer func() {
		b.mutex.Lock()
		b.electing = false
		b.mutex.Unlock()
	}()

	for {
		drain(b.answers)
		drain(b.coordinators)

		higher := b.higherPeers()
		for _, p := range higher {
			b.send(p, msgElection)
		}

		if len(higher) == 0 {
			b.becomeLeader()
			return
		}
		select {
		case <-b.answers:
			// alguien mayor esta vivo, sigue abajo esperando que se anuncie
		case <-b.coordinators:
			return // mientras esperaba se anuncio uno mayor: ya hay lider
		case <-b.done:
			return
		case <-time.After(b.config.ElectionTimeout):
			// nadie mayor contesto: el lider soy yo. Salvo que ya se haya anunciado uno mayor y este vivo:
			// si dos monitors arrancan a la vez el ELECTION puede llegar antes de que el otro escuche y
			// perderse (es UDP), pero su COORDINATOR si llega. Sin esto este se proclamaria igual.
			// Se hace el ping porque si la eleccion arranco porque se cayo el lider, el anotado es el viejo
			if !b.higherLeaderAlive() {
				b.becomeLeader()
			}
			return
		}
		// alguien mayor esta vivo y va a anunciarse. Si no lo hace, se reintenta
		if b.waitFor(b.coordinators, b.config.CoordinatorTimeout) {
			return
		}
		select {
		case <-b.done:
			return
		default:
		}
	}
}

func (b *Bully) becomeLeader() {
	for _, p := range b.config.Peers {
		b.send(p, msgCoordinator)
	}
	b.setLeader(b.config.ID)
}

func (b *Bully) setLeader(id int) {
	b.mutex.Lock()
	changed := !b.hasLeader || b.leader != id
	b.leader, b.hasLeader = id, true
	b.mutex.Unlock()
	if !changed {
		return
	}
	slog.Info("New leader", "leader", id, "me", b.config.ID)
	if id == b.config.ID {
		b.onLead()
	} else {
		b.onFollow()
	}
}

func (b *Bully) listen() {
	buf := make([]byte, maxMessageSize)
	for {
		n, _, err := b.conn.ReadFrom(buf)
		if err != nil {
			return
		}
		kind, from, ok := parse(string(buf[:n]))
		if !ok {
			continue
		}
		switch kind {
		case msgElection:
			if from < b.config.ID {
				if p, ok := b.peer(from); ok {
					b.send(p, msgAnswer)
				}
				go b.election()
			}
		case msgAnswer:
			notify(b.answers)
		case msgCoordinator:
			if from > b.config.ID {
				b.setLeader(from)
				notify(b.coordinators)
			} else {
				go b.election()
			}
		}
	}
}

// higherLeaderAlive dice si el lider anotado tiene id mayor y responde al healthcheck
func (b *Bully) higherLeaderAlive() bool {
	leader, ok := b.currentLeader()
	if !ok || leader <= b.config.ID {
		return false
	}
	return healthcheck.Ping(b.hostOf(leader), b.config.Timeout) == nil
}

func (b *Bully) currentLeader() (int, bool) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.leader, b.hasLeader
}

func (b *Bully) higherPeers() []Peer {
	var higher []Peer
	for _, p := range b.config.Peers {
		if p.ID > b.config.ID {
			higher = append(higher, p)
		}
	}
	return higher
}

func (b *Bully) peer(id int) (Peer, bool) {
	for _, p := range b.config.Peers {
		if p.ID == id {
			return p, true
		}
	}
	return Peer{}, false
}

func (b *Bully) hostOf(id int) string {
	p, _ := b.peer(id)
	return p.Host
}

func (b *Bully) send(p Peer, kind string) {
	addr, err := net.ResolveUDPAddr(network, net.JoinHostPort(p.Host, strconv.Itoa(b.config.Port)))
	if err != nil {
		return
	}
	_, _ = b.conn.WriteTo([]byte(fmt.Sprintf("%s %d", kind, b.config.ID)), addr)
}

func (b *Bully) waitFor(ch chan struct{}, d time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(d):
		return false
	case <-b.done:
		return false
	}
}

func (b *Bully) wait(d time.Duration) bool {
	select {
	case <-b.done:
		return false
	case <-time.After(d):
		return true
	}
}

func parse(s string) (kind string, from int, ok bool) {
	parts := strings.Fields(s)
	if len(parts) != 2 {
		return "", 0, false
	}
	id, err := strconv.Atoi(parts[1])
	return parts[0], id, err == nil
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func drain(ch chan struct{}) {
	select {
	case <-ch:
	default:
	}
}
