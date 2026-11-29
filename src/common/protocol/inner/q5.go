package inner

import (
	"bytes"
	"io"
)

// Q5Article es un articulo de 2021 en adelante con su cantidad de palabras
// stopwords -> above average filter, y above average filter -> gateway (Q5Result)
type Q5Article struct {
	URL   string
	Count uint32
}

// ClientQ5Article es un Q5Article con su header, para mandar en batch articulos de varios clientes
// stopwords -> above average filter
type ClientQ5Article struct {
	Header  Header
	Article Q5Article
}

// EncodeQ5Articles arma un solo mensaje con articulos de varios clientes (todos van al mismo above average).
// Formato:
//
//	uint8 opcode
//	uint32 cantidad de articulos
//	por articulo: ClientID, GatewayID, uint64 Seq, URL, uint32 Count
func EncodeQ5Articles(batch []ClientQ5Article) []byte {
	msg := append(make([]byte, 0, 5), byte(OpQ5Articles))
	msg = appendUint32(msg, uint32(len(batch)))
	for _, a := range batch {
		msg = appendString(msg, a.Header.ClientID)
		msg = appendString(msg, a.Header.GatewayID)
		msg = appendUint64(msg, a.Header.Seq)
		msg = appendString(msg, a.Article.URL)
		msg = appendUint32(msg, a.Article.Count)
	}
	return msg
}

// ClientQ5ArticleSize es lo que ocupa un articulo encodeado, sirve para cortar los batches por tamano
func ClientQ5ArticleSize(a ClientQ5Article) int {
	return 4*4 + 8 + len(a.Header.ClientID) + len(a.Header.GatewayID) + len(a.Article.URL)
}

func DecodeQ5Articles(data []byte) ([]ClientQ5Article, error) {
	r := bytes.NewReader(data)

	op, err := r.ReadByte()
	if err != nil {
		return nil, io.ErrUnexpectedEOF
	}
	if Opcode(op) != OpQ5Articles {
		return nil, ErrUnexpectedOpcode
	}
	n, err := readUint32(r)
	if err != nil {
		return nil, err
	}
	if int64(n)*24 > int64(r.Len()) { // cada articulo ocupa al menos 16 bytes y el Seq
		return nil, io.ErrUnexpectedEOF
	}
	batch := make([]ClientQ5Article, 0, n)
	for range n {
		var a ClientQ5Article
		if a.Header.ClientID, err = readString(r); err != nil {
			return nil, err
		}
		if a.Header.GatewayID, err = readString(r); err != nil {
			return nil, err
		}
		if a.Header.Seq, err = readUint64(r); err != nil {
			return nil, err
		}
		if a.Article, err = readQ5Article(r); err != nil {
			return nil, err
		}
		batch = append(batch, a)
	}
	if r.Len() != 0 {
		return nil, io.ErrShortBuffer
	}
	return batch, nil
}

func EncodeQ5Result(h Header, articles []Q5Article, sender, chunk int) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+12), OpQ5Result, h)
	msg = appendUint32(msg, uint32(sender))
	msg = appendUint32(msg, uint32(chunk))
	msg = appendUint32(msg, uint32(len(articles)))
	for _, a := range articles {
		msg = appendString(msg, a.URL)
		msg = appendUint32(msg, a.Count)
	}
	return msg
}

func DecodeQ5Result(data []byte) (Header, []Q5Article, int, int, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpQ5Result)
	if err != nil {
		return Header{}, nil, 0, 0, err
	}
	sender, err := readUint32(r)
	if err != nil {
		return Header{}, nil, 0, 0, err
	}
	chunk, err := readUint32(r)
	if err != nil {
		return Header{}, nil, 0, 0, err
	}
	n, err := readUint32(r)
	if err != nil {
		return Header{}, nil, 0, 0, err
	}
	if int64(n)*8 > int64(r.Len()) { // cada articulo ocupa al menos 8 bytes
		return Header{}, nil, 0, 0, io.ErrUnexpectedEOF
	}
	articles := make([]Q5Article, 0, n)
	for range n {
		a, err := readQ5Article(r)
		if err != nil {
			return Header{}, nil, 0, 0, err
		}
		articles = append(articles, a)
	}
	if r.Len() != 0 {
		return Header{}, nil, 0, 0, io.ErrShortBuffer
	}
	return h, articles, int(sender), int(chunk), nil
}

func readQ5Article(r *bytes.Reader) (Q5Article, error) {
	url, err := readString(r)
	if err != nil {
		return Q5Article{}, err
	}
	count, err := readUint32(r)
	if err != nil {
		return Q5Article{}, err
	}
	return Q5Article{URL: url, Count: count}, nil
}

// PartialAverage es el promedio parcial de un accumulator, guardado como suma y cantidad
// para poder juntar los de todos: palabras y abstracts anteriores a 2021.
// accumulator -> join average
type PartialAverage struct {
	Words     uint64
	Abstracts uint64
}

func EncodePartialAverage(h Header, p PartialAverage, sender int) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+20), OpPartialAverage, h)
	msg = appendUint64(msg, p.Words)
	msg = appendUint64(msg, p.Abstracts)
	return appendUint32(msg, uint32(sender))
}

func DecodePartialAverage(data []byte) (Header, PartialAverage, int, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpPartialAverage)
	if err != nil {
		return Header{}, PartialAverage{}, 0, err
	}
	words, err := readUint64(r)
	if err != nil {
		return Header{}, PartialAverage{}, 0, err
	}
	abstracts, err := readUint64(r)
	if err != nil {
		return Header{}, PartialAverage{}, 0, err
	}
	sender, err := readUint32(r)
	if err != nil {
		return Header{}, PartialAverage{}, 0, err
	}
	if r.Len() != 0 {
		return Header{}, PartialAverage{}, 0, io.ErrShortBuffer
	}
	return h, PartialAverage{Words: words, Abstracts: abstracts}, int(sender), nil
}

// Average es el promedio de palabras de los abstracts anteriores a 2021
// join average -> above average filter
type Average struct {
	Value float64
}

func EncodeAverage(h Header, avg Average) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+8), OpAverage, h)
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
