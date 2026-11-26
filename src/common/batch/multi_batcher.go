package batch

// flusher es lo que el MultiBatcher necesita de cada Batcher, asi puede tener batchers de tipos distintos
type flusher interface {
	Full() bool
	Empty() bool
	Flush() error
}

// MultiBatcher coordina los batchers de un nodo y maneja los acks.
// Los mensajes de entrada no se ackean apenas se procesan, sino que se van guardando sus acks y cuando
// hay que mandar se vacian todos los batchers juntos y recien ahi se ackea todo lo pendiente.
// Si el nodo se cae antes de eso, rabbit reentrega esos mensajes y se vuelven a batchear.
type MultiBatcher struct {
	batchers   []flusher
	maxPending int      // cuantos acks se guardan como maximo, tiene que ser <= prefetch del middleware
	pending    []func() // acks de los mensajes de entrada que esperan al proximo vaciado
}

// se le pasan todos los batchers del nodo, aunque sea uno solo
func NewMultiBatcher(maxPending int, batchers ...flusher) *MultiBatcher {
	return &MultiBatcher{batchers: batchers, maxPending: maxPending}
}

// Done se llama en vez de ack() cuando se termino de procesar un mensaje de entrada, o sea entre mensajes:
// es el unico lugar (ademas de FlushAll) donde se manda.
// Si los buffers estan vacios no hay nada en memoria y se ackea ya (ej. el EOF, que viene despues de un FlushAll,
// si se guardara su ack y era el ultimo cliente quedaria sin ack para siempre).
// Si no, el ack espera al proximo vaciado. Se vacia todo si algun batcher paso el limite
// o si se llego a maxPending, porque rabbit no va a mandar mas
func (m *MultiBatcher) Done(ack func()) error {
	if m.empty() {
		ack()
		return nil
	}
	m.pending = append(m.pending, ack)
	if m.full() || len(m.pending) >= m.maxPending {
		return m.FlushAll()
	}
	return nil
}

// FlushAll manda todos los batchers y despues ackea lo pendiente. Se usa antes de reenviar un EOF,
// asi las cosas del cliente llegan antes que su EOF (tambien salen las de otros clientes, que solo llegan antes).
// El orden importa: primero publicar, despues ackear. Si falla un publish no se ackea nada,
// rabbit reentrega y se vuelve a batchear (puede salir algo repetido, esto lo resolvemos con un id deterministico)
func (m *MultiBatcher) FlushAll() error {
	for _, b := range m.batchers {
		if err := b.Flush(); err != nil {
			return err
		}
	}
	for _, ack := range m.pending {
		ack()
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
