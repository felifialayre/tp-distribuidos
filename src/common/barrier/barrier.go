// Package barrier coordina el cierre de un cliente cuando hay varias replicas
// produciendo hacia el mismo nodo.
package barrier

import "tp-distribuidos/common/codec"

type Barrier struct {
	senders  []bool // senders[i] = la replica i ya aviso
	received int    // cuantos true hay en senders
	finished bool   // ya se hizo el cierre
}

// New crea la barrera de un cliente, expected es la cantidad de replicas que le
// van a avisar (el *_AMOUNT del nodo de arriba).
func New(expected int) *Barrier {
	return &Barrier{senders: make([]bool, expected)}
}

// Add marca que la replica sender aviso. Devuelve true solo la primera vez, un
// emisor repetido, o fuera de rango, no cambia el estado.
func (b *Barrier) Add(sender int) bool {
	if sender < 0 || sender >= len(b.senders) || b.senders[sender] {
		return false
	}
	b.senders[sender] = true
	b.received++
	return true
}

// Complete dice si ya avisaron todas las replicas.
func (b *Barrier) Complete() bool {
	return b.received == len(b.senders)
}

// TryFinish devuelve true UNA sola vez, cuando la barrera esta completa y todavia
// no se cerro. La idea es que en caso de caídas se vuelva a construir el estado
// de la barrera y puede volver a dar true
// Esta separado de Complete porque algunos nodos tienen condiciones adicionales como
// el image downloader que espera que no queden descargas en curso y el above
// average filter espera tambien el promedio.
// Flujo:
// complete -> true -> reviso siguiente condición -> try_finish()
func (b *Barrier) TryFinish() bool {
	if b.finished || !b.Complete() {
		return false
	}
	b.finished = true
	return true
}

// Finished dice si ya se cerro. Sirve para resends de clientes ya cerrados.
func (b *Barrier) Finished() bool {
	return b.finished
}

// EncodeTo escribe la barrera para el snapshot del wal
func (b *Barrier) EncodeTo(w *codec.Writer) {
	w.Uint32(uint32(len(b.senders)))
	for _, sent := range b.senders {
		w.Bool(sent)
	}
	w.Bool(b.finished)
}

// Decode lee una barrera escrita con EncodeTo. received no se guarda, se recalcula
func Decode(r *codec.Reader) *Barrier {
	b := &Barrier{senders: make([]bool, r.Len())}
	for i := range b.senders {
		b.senders[i] = r.Bool()
		if b.senders[i] {
			b.received++
		}
	}
	b.finished = r.Bool()
	return b
}
