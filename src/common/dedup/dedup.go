package dedup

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
