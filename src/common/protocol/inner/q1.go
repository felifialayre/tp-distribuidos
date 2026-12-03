package inner

import (
	"bytes"
	"io"
)

type Q1Result struct {
	URL          string
	DateModified string
}

type ClientQ1Result struct {
	Header Header
	Result Q1Result
}

func EncodeQ1Results(batch []ClientQ1Result) []byte {
	msg := append(make([]byte, 0, opcodeSize+uint32Size), byte(OpQ1Results))
	msg = appendUint32(msg, uint32(len(batch)))
	for _, res := range batch {
		msg = appendItemHeader(msg, res.Header)
		msg = appendString(msg, res.Result.URL)
		msg = appendString(msg, res.Result.DateModified)
	}
	return msg
}

func ClientQ1ResultSize(res ClientQ1Result) int {
	return itemHeaderSize(res.Header) + 2*stringPrefixSize + len(res.Result.URL) + len(res.Result.DateModified)
}

func DecodeQ1Results(data []byte) ([]ClientQ1Result, error) {
	r := bytes.NewReader(data)

	n, err := readBatchStart(r, OpQ1Results)
	if err != nil {
		return nil, err
	}
	if int64(n)*minClientQ1ResultSize > int64(r.Len()) {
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
