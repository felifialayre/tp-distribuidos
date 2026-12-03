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

type EndOfResults struct {
	Header Header
	Query  Query
	Sender int
}

func DecodeEndOfResults(data []byte) (EndOfResults, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpEndOfResults)
	if err != nil {
		return EndOfResults{}, err
	}
	q, err := r.ReadByte()
	if err != nil {
		return EndOfResults{}, io.ErrUnexpectedEOF
	}
	sender, err := readUint32(r)
	if err != nil {
		return EndOfResults{}, err
	}
	if r.Len() != 0 {
		return EndOfResults{}, io.ErrShortBuffer
	}
	return EndOfResults{Header: h, Query: Query(q), Sender: int(sender)}, nil
}
