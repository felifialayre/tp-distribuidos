package inner

import (
	"bytes"
	"io"
)

type WordCount struct {
	Word  string
	Count uint32
}

// stopwords -> accumulator
// las palabras de un abstract y su fecha (el accumulator la usa para el promedio de Q5).
// Van en batch, cada una con su header porque en un mensaje hay de varios clientes
type Words struct {
	Header       Header
	Words        []string
	DateModified string
}

// EncodeWords arma un solo mensaje con las palabras de varios abstracts (todos van al mismo accumulator).
// Formato:
//
//	uint8 opcode
//	uint32 cantidad de abstracts
//	por abstract: ClientID, GatewayID, uint64 Seq, uint32 cantidad + palabras, DateModified
func EncodeWords(batch []Words) []byte {
	msg := append(make([]byte, 0, 5), byte(OpWords))
	msg = appendUint32(msg, uint32(len(batch)))
	for _, w := range batch {
		msg = appendString(msg, w.Header.ClientID)
		msg = appendString(msg, w.Header.GatewayID)
		msg = appendUint64(msg, w.Header.Seq)
		msg = appendStrings(msg, w.Words)
		msg = appendString(msg, w.DateModified)
	}
	return msg
}

// WordsSize es lo que ocupa un abstract encodeado, sirve para cortar los batches por tamano
func WordsSize(w Words) int {
	size := 4*4 + 8 + len(w.Header.ClientID) + len(w.Header.GatewayID) + len(w.DateModified)
	for _, word := range w.Words {
		size += 4 + len(word)
	}
	return size
}

func DecodeWords(data []byte) ([]Words, error) {
	r := bytes.NewReader(data)

	op, err := r.ReadByte()
	if err != nil {
		return nil, io.ErrUnexpectedEOF
	}
	if Opcode(op) != OpWords {
		return nil, ErrUnexpectedOpcode
	}
	n, err := readUint32(r)
	if err != nil {
		return nil, err
	}
	if int64(n)*24 > int64(r.Len()) { // cada abstract ocupa al menos 4 largos de 4 bytes y el Seq
		return nil, io.ErrUnexpectedEOF
	}
	batch := make([]Words, 0, n)
	for range n {
		var w Words
		if w.Header.ClientID, err = readString(r); err != nil {
			return nil, err
		}
		if w.Header.GatewayID, err = readString(r); err != nil {
			return nil, err
		}
		if w.Header.Seq, err = readUint64(r); err != nil {
			return nil, err
		}
		if w.Words, err = readStrings(r); err != nil {
			return nil, err
		}
		if w.DateModified, err = readString(r); err != nil {
			return nil, err
		}
		batch = append(batch, w)
	}
	if r.Len() != 0 {
		return nil, io.ErrShortBuffer
	}
	return batch, nil
}

func EncodeWordCounts(h Header, counts []WordCount) []byte {
	return encodeCounts(OpWordCounts, h, counts)
}

func DecodeWordCounts(data []byte) (Header, []WordCount, error) {
	return decodeCounts(OpWordCounts, data)
}

func EncodeQ4Result(h Header, counts []WordCount) []byte {
	return encodeCounts(OpQ4Result, h, counts)
}

func DecodeQ4Result(data []byte) (Header, []WordCount, error) {
	return decodeCounts(OpQ4Result, data)
}

func encodeCounts(op Opcode, h Header, counts []WordCount) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+4), op, h)
	msg = appendUint32(msg, uint32(len(counts)))
	for _, c := range counts {
		msg = appendString(msg, c.Word)
		msg = appendUint32(msg, c.Count)
	}
	return msg
}

func decodeCounts(op Opcode, data []byte) (Header, []WordCount, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, op)
	if err != nil {
		return Header{}, nil, err
	}
	n, err := readUint32(r)
	if err != nil {
		return Header{}, nil, err
	}
	if int64(n)*8 > int64(r.Len()) {
		return Header{}, nil, io.ErrUnexpectedEOF
	}
	counts := make([]WordCount, 0, n)
	for range n {
		word, err := readString(r)
		if err != nil {
			return Header{}, nil, err
		}
		count, err := readUint32(r)
		if err != nil {
			return Header{}, nil, err
		}
		counts = append(counts, WordCount{Word: word, Count: count})
	}
	if r.Len() != 0 {
		return Header{}, nil, io.ErrShortBuffer
	}
	return h, counts, nil
}
