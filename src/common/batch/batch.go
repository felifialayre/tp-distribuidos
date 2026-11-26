package batch

// Batcher abstraccion para manejar los batches de forma generica, hay un buffer por destino (key).
// Solo junta y manda, no sabe nada de acks: eso lo maneja el MultiBatcher, que decide cuando mandar
type Batcher[K comparable, T any] struct {
	maxBytes int                // cuanto puede pesar un buffer, pasado eso esta lleno (se puede pasar un poco)
	size     func(T) int        // cuanto pesa un item encodeado
	flush    func(K, []T) error // manda el batch a su respectivo destino (la función usa el protocolo del nodo)
	buffers  map[K]*buffer[T]   // un buffer por destino, se borra cuando se manda
	full     bool               // marca si algun buffer paso maxBytes
}

type buffer[T any] struct {
	items []T
	size  int
}

func NewBatcher[K comparable, T any](maxBytes int, size func(T) int, flush func(key K, items []T) error) *Batcher[K, T] {
	return &Batcher[K, T]{
		maxBytes: maxBytes,
		size:     size,
		flush:    flush,
		buffers:  make(map[K]*buffer[T]),
	}
}

// Add agrega el item al buffer de su destino. El buffer se puede pasar un poco del limite,
// asi nunca se corta un mensaje de entrada al medio.
func (b *Batcher[K, T]) Add(key K, item T) {
	buf, ok := b.buffers[key]
	if !ok {
		buf = &buffer[T]{}
		b.buffers[key] = buf
	}
	buf.items = append(buf.items, item)
	buf.size += b.size(item)
	b.full = b.full || buf.size >= b.maxBytes
}

// Full dice si algun buffer paso el limite
func (b *Batcher[K, T]) Full() bool {
	return b.full
}

// Empty dice si no hay nada guardado
func (b *Batcher[K, T]) Empty() bool {
	return len(b.buffers) == 0
}

// Flush manda cada buffer y lo borra. Si falla uno corta ahi, los que quedan se mandan en el proximo
func (b *Batcher[K, T]) Flush() error {
	for key, buf := range b.buffers {
		if err := b.flush(key, buf.items); err != nil {
			return err
		}
		delete(b.buffers, key)
	}
	b.full = false
	return nil
}
