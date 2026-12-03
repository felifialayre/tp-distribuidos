package inner

import (
	"bytes"
	"io"
)

type Query uint8

const (
	Q1 Query = iota + 1
	Q2
	Q3
	Q4
	Q5
)

func EncodeEndOfResults(h Header, q Query, sender int) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+uint8Size+uint32Size), OpEndOfResults, h)
	msg = append(msg, byte(q))
	return appendUint32(msg, uint32(sender))
}

func DecodeEndOfResults(data []byte) (Header, Query, int, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpEndOfResults)
	if err != nil {
		return Header{}, 0, 0, err
	}
	q, err := r.ReadByte()
	if err != nil {
		return Header{}, 0, 0, io.ErrUnexpectedEOF
	}
	sender, err := readUint32(r)
	if err != nil {
		return Header{}, 0, 0, err
	}
	if r.Len() != 0 {
		return Header{}, 0, 0, io.ErrShortBuffer
	}
	return h, Query(q), int(sender), nil
}
