package inner

import (
	"bytes"
	"io"
)

func EncodeQ4Result(h Header, counts []WordCount, sender int) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+2*uint32Size), OpQ4Result, h)
	msg = appendUint32(msg, uint32(sender))
	return appendCounts(msg, counts)
}

type Q4Result struct {
	Header Header
	Counts []WordCount
	Sender int
}

func DecodeQ4Result(data []byte) (Q4Result, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpQ4Result)
	if err != nil {
		return Q4Result{}, err
	}
	sender, err := readUint32(r)
	if err != nil {
		return Q4Result{}, err
	}
	counts, err := readCounts(r)
	if err != nil {
		return Q4Result{}, err
	}
	if r.Len() != 0 {
		return Q4Result{}, io.ErrShortBuffer
	}
	return Q4Result{Header: h, Counts: counts, Sender: int(sender)}, nil
}
