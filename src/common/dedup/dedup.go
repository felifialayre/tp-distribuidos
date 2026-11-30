package dedup

import "tp-distribuidos/common/codec"

// Set son los ids de un flujo de UN cliente que ya se procesaron.
type Set struct {
	seen map[uint64]struct{}
}

func New() *Set {
	return &Set{seen: make(map[uint64]struct{})}
}

// Seen dice si el id ya se proceso. Va antes de aplicar cualquier efecto.
func (s *Set) Seen(id uint64) bool {
	_, repeated := s.seen[id]
	return repeated
}

// Mark anota que el id ya se proceso.
func (s *Set) Mark(id uint64) {
	s.seen[id] = struct{}{}
}

// EncodeTo escribe el set para el snapshot del wal
func (s *Set) EncodeTo(w *codec.Writer) {
	w.Uint32(uint32(len(s.seen)))
	for id := range s.seen {
		w.Uint64(id)
	}
}

// Decode lee un set escrito con EncodeTo
func Decode(r *codec.Reader) *Set {
	n := r.Len()
	s := &Set{seen: make(map[uint64]struct{}, n)}
	for range n {
		s.seen[r.Uint64()] = struct{}{}
	}
	return s
}
