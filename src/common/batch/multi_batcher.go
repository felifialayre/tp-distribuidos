package batch

// flusher es lo que el MultiBatcher necesita de cada Batcher, asi puede tener batchers de tipos distintos
type flusher interface {
	Full() bool
	Empty() bool
	Flush() error
}

// Log es lo que el MultiBatcher necesita del wal: anotar los mensajes de entrada despues de publicar
// su salida y hacer un fsync antes de ackearlos
type Log interface {
	Append(entry []byte) error
	Sync() error
}

// un mensaje de entrada ya procesado que espera al proximo vaciado
type pendingMsg struct {
	ack   func()
	entry []byte // el mensaje tal cual llego, va al wal despues de publicar. nil si no cambia el estado
}

// MultiBatcher coordina los batchers de un nodo y maneja los acks.
// Los mensajes de entrada no se ackean apenas se procesan, sino que se van guardando sus acks y cuando
// hay que mandar se vacian todos los batchers juntos y recien ahi se ackea todo lo pendiente.
// Si el nodo se cae antes de eso, rabbit reentrega esos mensajes y se vuelven a batchear.
type MultiBatcher struct {
	batchers   []flusher
	maxPending int          // cuantos acks se guardan como maximo, tiene que ser <= prefetch del middleware
	pending    []pendingMsg // mensajes de entrada que esperan al proximo vaciado
	log        Log          // nil si el nodo no tiene wal
}

// se le pasan el wal (o nil) y todos los batchers del nodo, aunque sea uno solo
func NewMultiBatcher(maxPending int, log Log, batchers ...flusher) *MultiBatcher {
	return &MultiBatcher{batchers: batchers, maxPending: maxPending, log: log}
}

// Done se llama en vez de ack() cuando se termino de procesar un mensaje de entrada, o sea entre mensajes:
// es el unico lugar (ademas de Flush y FlushAll) donde se manda.
// Si los buffers estan vacios no hay nada en memoria y se ackea ya (ej. el EOF, que viene despues de un Flush,
// si se guardara su ack y era el ultimo cliente quedaria sin ack para siempre).
// Si no, el ack espera al proximo vaciado. Se vacia todo si algun batcher paso el limite
// o si se llego a maxPending, porque rabbit no va a mandar mas.
// entry es el mensaje de entrada, va al wal recien cuando su salida ya se publico.
// nil si el mensaje no cambia el estado del nodo y no hace falta loggearlo
func (m *MultiBatcher) Done(ack func(), entry []byte) error {
	m.pending = append(m.pending, pendingMsg{ack: ack, entry: entry})
	if m.empty() {
		return m.commit() // no hay nada sin publicar, se loggea y ackea ya
	}
	if m.full() || len(m.pending) >= m.maxPending {
		return m.FlushAll()
	}
	return nil
}

// Flush manda todos los batchers pero no toca el wal ni ackea: los pendientes siguen esperando.
// Se usa antes de reenviar un EOF, asi las cosas del cliente llegan antes que su EOF (tambien salen las
// de otros clientes, que solo llegan antes). El commit lo hace el Done del EOF, con el EOF ya en pendientes:
// si se commiteara aca, el snapshot del Sync guardaria el cliente cerrado sin el EOF en el wal, y si el nodo
// se cae antes de reenviarlo, al volver lo toma como repetido y el EOF no sale nunca
func (m *MultiBatcher) Flush() error {
	for _, b := range m.batchers {
		if err := b.Flush(); err != nil {
			return err
		}
	}
	return nil
}

// FlushAll manda todos los batchers, despues loggea lo pendiente en el wal y recien ahi lo ackea.
// El orden importa: primero publicar, despues ackear. Si falla un publish no se ackea nada,
// rabbit reentrega y se vuelve a batchear (puede salir algo repetido, esto lo resolvemos con un id deterministico)
func (m *MultiBatcher) FlushAll() error {
	if err := m.Flush(); err != nil {
		return err
	}
	return m.commit()
}

// commit: append de cada pendiente -> un solo fsync -> ack de todos.
func (m *MultiBatcher) commit() error {
	if m.log != nil {
		appended := false
		for _, p := range m.pending {
			if p.entry == nil {
				continue
			}
			if err := m.log.Append(p.entry); err != nil {
				return err
			}
			appended = true
		}
		if appended {
			if err := m.log.Sync(); err != nil {
				return err
			}
		}
	}
	for _, p := range m.pending {
		p.ack()
	}
	m.pending = nil
	return nil
}

func (m *MultiBatcher) empty() bool {
	for _, b := range m.batchers {
		if !b.Empty() {
			return false
		}
	}
	return true
}

func (m *MultiBatcher) full() bool {
	for _, b := range m.batchers {
		if b.Full() {
			return true
		}
	}
	return false
}
