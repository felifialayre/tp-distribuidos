package inner

import (
	"bytes"
	"io"
)

type Q5Article struct {
	URL   string
	Count uint32
}

type ClientQ5Article struct {
	Header  Header
	Article Q5Article
}

func EncodeQ5Articles(batch []ClientQ5Article) []byte {
	msg := append(make([]byte, 0, opcodeSize+uint32Size), byte(OpQ5Articles))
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
	return itemHeaderSize(a.Header) + stringPrefixSize + len(a.Article.URL) + uint32Size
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
	if int64(n)*minClientQ5ArticleSize > int64(r.Len()) {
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
	msg := appendHeader(make([]byte, 0, headerSize(h)+3*uint32Size), OpQ5Result, h)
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
	if int64(n)*minQ5ArticleSize > int64(r.Len()) {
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
