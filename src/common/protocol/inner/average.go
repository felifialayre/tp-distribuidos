package inner

import (
	"bytes"
	"io"
)

// PartialAverage es el promedio parcial de un accumulator, guardado como suma y cantidad
// para poder juntar los de todos: palabras y abstracts anteriores a 2021.
// accumulator -> join average
type PartialAverage struct {
	Words     uint64
	Abstracts uint64
}

func EncodePartialAverage(h Header, p PartialAverage, sender int) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+2*uint64Size+uint32Size), OpPartialAverage, h)
	msg = appendUint64(msg, p.Words)
	msg = appendUint64(msg, p.Abstracts)
	return appendUint32(msg, uint32(sender))
}

type ClientPartialAverage struct {
	Header  Header
	Partial PartialAverage
	Sender  int
}

func DecodePartialAverage(data []byte) (ClientPartialAverage, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpPartialAverage)
	if err != nil {
		return ClientPartialAverage{}, err
	}
	words, err := readUint64(r)
	if err != nil {
		return ClientPartialAverage{}, err
	}
	abstracts, err := readUint64(r)
	if err != nil {
		return ClientPartialAverage{}, err
	}
	sender, err := readUint32(r)
	if err != nil {
		return ClientPartialAverage{}, err
	}
	if r.Len() != 0 {
		return ClientPartialAverage{}, io.ErrShortBuffer
	}
	return ClientPartialAverage{Header: h, Partial: PartialAverage{Words: words, Abstracts: abstracts}, Sender: int(sender)}, nil
}

// Average es el promedio de palabras de los abstracts anteriores a 2021
// join average -> above average filter
type Average struct {
	Value float64
}

func EncodeAverage(h Header, avg Average) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+float64Size), OpAverage, h)
	return appendFloat64(msg, avg.Value)
}

func DecodeAverage(data []byte) (Header, Average, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpAverage)
	if err != nil {
		return Header{}, Average{}, err
	}
	value, err := readFloat64(r)
	if err != nil {
		return Header{}, Average{}, err
	}
	if r.Len() != 0 {
		return Header{}, Average{}, io.ErrShortBuffer
	}
	return h, Average{Value: value}, nil
}
