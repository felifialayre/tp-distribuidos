package inner

import (
	"bytes"
	"io"
)

// workers -> gateway
// los resultados de cada query

// numero de query a la que pertenece el resultado
type Query uint8

const (
	Q1 Query = iota + 1
	Q2
	Q3
	Q4
	Q5
)

// Q1Result es una fila de la salida de Q1
type Q1Result struct {
	URL          string
	DateModified string
}

// Van en batch, cada uno con su header porque en un mensaje hay de varios clientes (del mismo gateway)
type ClientQ1Result struct {
	Header Header
	Result Q1Result
}

// EncodeQ1Results arma un solo mensaje con varios resultados de Q1 (todos van al mismo gateway).
// Formato:
//
//	uint8 opcode
//	uint32 cantidad de resultados
//	por resultado: ClientID, GatewayID, uint64 Seq, URL, DateModified
func EncodeQ1Results(batch []ClientQ1Result) []byte {
	msg := append(make([]byte, 0, 5), byte(OpQ1Results))
	msg = appendUint32(msg, uint32(len(batch)))
	for _, res := range batch {
		msg = appendItemHeader(msg, res.Header)
		msg = appendString(msg, res.Result.URL)
		msg = appendString(msg, res.Result.DateModified)
	}
	return msg
}

// ClientQ1ResultSize es lo que ocupa un resultado encodeado, sirve para cortar los batches por tamano
func ClientQ1ResultSize(res ClientQ1Result) int {
	return itemHeaderSize(res.Header) + 2*4 + len(res.Result.URL) + len(res.Result.DateModified)
}

func DecodeQ1Results(data []byte) ([]ClientQ1Result, error) {
	r := bytes.NewReader(data)

	n, err := readBatchStart(r, OpQ1Results)
	if err != nil {
		return nil, err
	}
	if int64(n)*24 > int64(r.Len()) { // cada resultado ocupa al menos 4 largos de 4 bytes y el Seq
		return nil, io.ErrUnexpectedEOF
	}
	batch := make([]ClientQ1Result, 0, n)
	for range n {
		var res ClientQ1Result
		if res.Header, err = readItemHeader(r); err != nil {
			return nil, err
		}
		if res.Result.URL, err = readString(r); err != nil {
			return nil, err
		}
		if res.Result.DateModified, err = readString(r); err != nil {
			return nil, err
		}
		batch = append(batch, res)
	}
	if r.Len() != 0 {
		return nil, io.ErrShortBuffer
	}
	return batch, nil
}

// Q2Result es una biografia con su imagen ya descargada (puede venir vacia si el
// articulo no tenia imagen)

// Q2Result viene con el título del artículo, su URL y los bytes de la imágen
// si la URL venía vacía, los bytes de la imágen también lo harán.
type Q2Result struct {
	Name       string
	URL        string
	ImageBytes []byte
}

func EncodeQ2Result(h Header, res Q2Result) []byte {
	size := headerSize(h) + 3*4 + len(res.Name) + len(res.URL) + len(res.ImageBytes)
	msg := appendHeader(make([]byte, 0, size), OpQ2Result, h)
	msg = appendString(msg, res.Name)
	msg = appendString(msg, res.URL)
	return appendString(msg, string(res.ImageBytes))
}

func DecodeQ2Result(data []byte) (Header, Q2Result, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpQ2Result)
	if err != nil {
		return Header{}, Q2Result{}, err
	}
	name, err := readString(r)
	if err != nil {
		return Header{}, Q2Result{}, err
	}
	url, err := readString(r)
	if err != nil {
		return Header{}, Q2Result{}, err
	}
	image, err := readString(r)
	if err != nil {
		return Header{}, Q2Result{}, err
	}
	if r.Len() != 0 {
		return Header{}, Q2Result{}, io.ErrShortBuffer
	}
	return h, Q2Result{Name: name, URL: url, ImageBytes: []byte(image)}, nil
}

// Q3Result son palabras que ya aparecieron en articulos en ingles y en frances
type Q3Result struct {
	Words []string
}

// Van en batch, cada uno con su header porque en un mensaje hay de varios clientes (del mismo gateway).
// Son las palabras que completo una fila, el Seq de esa fila sirve para reconocer repetidos
type ClientQ3Result struct {
	Header Header
	Result Q3Result
}

// EncodeQ3Results arma un solo mensaje con los resultados de Q3 de varias filas (todos van al mismo gateway).
// Formato:
//
//	uint8 opcode
//	uint32 cantidad de resultados
//	uint32 join que lo manda
//	por resultado: ClientID, GatewayID, uint64 Seq, uint32 cantidad de palabras + cada una
func EncodeQ3Results(batch []ClientQ3Result, sender int) []byte {
	msg := append(make([]byte, 0, 9), byte(OpQ3Results))
	msg = appendUint32(msg, uint32(len(batch)))
	msg = appendUint32(msg, uint32(sender))
	for _, res := range batch {
		msg = appendItemHeader(msg, res.Header)
		msg = appendStrings(msg, res.Result.Words)
	}
	return msg
}

// ClientQ3ResultSize es lo que ocupa un resultado encodeado, sirve para cortar los batches por tamano
func ClientQ3ResultSize(res ClientQ3Result) int {
	size := itemHeaderSize(res.Header) + 4
	for _, word := range res.Result.Words {
		size += 4 + len(word)
	}
	return size
}

func DecodeQ3Results(data []byte) ([]ClientQ3Result, int, error) {
	r := bytes.NewReader(data)

	n, err := readBatchStart(r, OpQ3Results)
	if err != nil {
		return nil, 0, err
	}
	sender, err := readUint32(r)
	if err != nil {
		return nil, 0, err
	}
	if int64(n)*20 > int64(r.Len()) { // cada resultado ocupa al menos 3 largos de 4 bytes y el Seq
		return nil, 0, io.ErrUnexpectedEOF
	}
	batch := make([]ClientQ3Result, 0, n)
	for range n {
		var res ClientQ3Result
		if res.Header, err = readItemHeader(r); err != nil {
			return nil, 0, err
		}
		if res.Result.Words, err = readStrings(r); err != nil {
			return nil, 0, err
		}
		batch = append(batch, res)
	}
	if r.Len() != 0 {
		return nil, 0, io.ErrShortBuffer
	}
	return batch, int(sender), nil
}

func EncodeEndOfResults(h Header, q Query, sender int) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+5), OpEndOfResults, h)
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
