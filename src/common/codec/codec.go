// Package codec pasa campos sueltos a bytes y de vuelta. Lo usan los nodos para serializar su estado
// en los snapshots del wal
package codec

import (
	"encoding/binary"
	"errors"
	"math"
)

var ErrShort = errors.New("codec: not enough data")

// Writer va agregando campos al final del buffer
type Writer struct {
	buf []byte
}

func (w *Writer) Uint32(v uint32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, v)
}

func (w *Writer) Uint64(v uint64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, v)
}

func (w *Writer) Int(v int) {
	w.Uint64(uint64(int64(v)))
}

func (w *Writer) Float64(v float64) {
	w.Uint64(math.Float64bits(v))
}

func (w *Writer) Bool(v bool) {
	if v {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

func (w *Writer) String(s string) {
	w.Uint32(uint32(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *Writer) Bytes() []byte {
	return w.buf
}

// Reader lee los campos en el mismo orden en que se escribieron. Si falta data se queda con el error
// y devuelve ceros de ahi en mas: se chequea una sola vez al final con Err
type Reader struct {
	data []byte
	err  error
}

func NewReader(data []byte) *Reader {
	return &Reader{data: data}
}

func (r *Reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if len(r.data) < n {
		r.err = ErrShort
		return nil
	}
	b := r.data[:n]
	r.data = r.data[n:]
	return b
}

func (r *Reader) Uint32() uint32 {
	b := r.take(4)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint32(b)
}

func (r *Reader) Uint64() uint64 {
	b := r.take(8)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (r *Reader) Int() int {
	return int(int64(r.Uint64()))
}

func (r *Reader) Float64() float64 {
	return math.Float64frombits(r.Uint64())
}

func (r *Reader) Bool() bool {
	b := r.take(1)
	return b != nil && b[0] == 1
}

func (r *Reader) String() string {
	n := r.Uint32()
	b := r.take(int(n))
	if b == nil {
		return ""
	}
	return string(b)
}

// Err devuelve el error si falto data o si sobro: el estado tiene que ocupar el buffer justo
func (r *Reader) Err() error {
	if r.err == nil && len(r.data) > 0 {
		return errors.New("codec: trailing data")
	}
	return r.err
}

// Len dice cuantos elementos hay que leer y frena si el numero es mas grande que lo que queda
// (cada elemento ocupa al menos un byte), asi un buffer roto no hace reservar memoria de mas
func (r *Reader) Len() int {
	n := int(r.Uint32())
	if n > len(r.data) {
		r.err = ErrShort
		return 0
	}
	return n
}
