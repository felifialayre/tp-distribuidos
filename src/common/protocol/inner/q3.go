package inner

import (
	"bytes"
	"io"
)

type Q3Result struct {
	Words []string
}

type ClientQ3Result struct {
	Header Header
	Result Q3Result
}

func EncodeQ3Results(batch []ClientQ3Result, sender int) []byte {
	msg := append(make([]byte, 0, opcodeSize+2*uint32Size), byte(OpQ3Results))
	msg = appendUint32(msg, uint32(len(batch)))
	msg = appendUint32(msg, uint32(sender))
	for _, res := range batch {
		msg = appendItemHeader(msg, res.Header)
		msg = appendStrings(msg, res.Result.Words)
	}
	return msg
}

func ClientQ3ResultSize(res ClientQ3Result) int {
	size := itemHeaderSize(res.Header) + uint32Size
	for _, word := range res.Result.Words {
		size += stringPrefixSize + len(word)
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
	if int64(n)*minClientQ3ResultSize > int64(r.Len()) {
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
