// Package closed guarda los clientes que ya cerraron en un nodo. Cuando un cliente termina se borra
// todo su estado y queda solo su id con la hora en que cerro (la lapida). Asi lo que llegue despues
// (repetidos de un nodo que se cayo y volvio) se descarta en vez de crearle un estado nuevo que nunca
// se cerraria. Pasado el TTL ya no puede llegar nada mas de ese cliente y la lapida se borra
package closed

import (
	"time"

	"tp-distribuidos/common/codec"
)

// TTL tiene que ser bastante mas largo que lo que puede tardar en llegar un repetido
const TTL = 10 * time.Minute

type Set struct {
	closedAt map[string]time.Time
}

func New() *Set {
	return &Set{closedAt: make(map[string]time.Time)}
}

// Add anota que el cliente cerro
func (s *Set) Add(clientID string) {
	s.closedAt[clientID] = time.Now()
}

// Has dice si el cliente ya cerro
func (s *Set) Has(clientID string) bool {
	_, ok := s.closedAt[clientID]
	return ok
}

// Prune borra las lapidas vencidas. Se llama al tomar el snapshot y no al aplicar un mensaje:
// depende de la hora, y el apply tiene que dar lo mismo en el restore
func (s *Set) Prune() {
	now := time.Now()
	for clientID, closedAt := range s.closedAt {
		if now.Sub(closedAt) > TTL {
			delete(s.closedAt, clientID)
		}
	}
}

// EncodeTo escribe las lapidas para el snapshot del wal
func (s *Set) EncodeTo(w *codec.Writer) {
	w.Uint32(uint32(len(s.closedAt)))
	for clientID, closedAt := range s.closedAt {
		w.String(clientID)
		w.Uint64(uint64(closedAt.UnixNano()))
	}
}

// Decode lee las lapidas escritas con EncodeTo
func Decode(r *codec.Reader) *Set {
	s := New()
	for range r.Len() {
		clientID := r.String()
		s.closedAt[clientID] = time.Unix(0, int64(r.Uint64()))
	}
	return s
}
