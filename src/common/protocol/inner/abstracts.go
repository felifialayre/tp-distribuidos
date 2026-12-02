package inner

import (
	"bytes"
	"io"
)

// filter/splitter -> filter de stopwords

// Abstract es lo que necesitan Q3, Q4 y Q5 de cada articulo
type Abstract struct {
	URL          string
	Lang         string
	DateModified string
	Text         string
}

func (a *Abstract) fields() []*string {
	return []*string{&a.URL, &a.Lang, &a.DateModified, &a.Text}
}

// Van en batch, cada uno con su header porque en un mensaje hay de varios clientes
type ClientAbstract struct {
	Header   Header
	Abstract Abstract
}

// EncodeAbstracts arma un solo mensaje con varios abstracts (todos van a la misma replica de stopwords).
// Formato:
//
//	uint8 opcode
//	uint32 cantidad de abstracts
//	por abstract: ClientID, GatewayID, uint64 Seq, URL, Lang, DateModified, Text
func EncodeAbstracts(batch []ClientAbstract) []byte {
	msg := append(make([]byte, 0, 5), byte(OpAbstracts))
	msg = appendUint32(msg, uint32(len(batch)))
	for _, a := range batch {
		msg = appendItemHeader(msg, a.Header)
		for _, field := range a.Abstract.fields() {
			msg = appendString(msg, *field)
		}
	}
	return msg
}

// ClientAbstractSize es lo que ocupa un abstract encodeado, sirve para cortar los batches por tamano
func ClientAbstractSize(a ClientAbstract) int {
	size := itemHeaderSize(a.Header)
	for _, field := range a.Abstract.fields() {
		size += 4 + len(*field)
	}
	return size
}

func DecodeAbstracts(data []byte) ([]ClientAbstract, error) {
	r := bytes.NewReader(data)

	n, err := readBatchStart(r, OpAbstracts)
	if err != nil {
		return nil, err
	}
	if int64(n)*32 > int64(r.Len()) { // cada abstract ocupa al menos 6 largos de 4 bytes y el Seq
		return nil, io.ErrUnexpectedEOF
	}
	batch := make([]ClientAbstract, 0, n)
	for range n {
		var a ClientAbstract
		if a.Header, err = readItemHeader(r); err != nil {
			return nil, err
		}
		for _, field := range a.Abstract.fields() {
			if *field, err = readString(r); err != nil {
				return nil, err
			}
		}
		batch = append(batch, a)
	}
	if r.Len() != 0 {
		return nil, io.ErrShortBuffer
	}
	return batch, nil
}
