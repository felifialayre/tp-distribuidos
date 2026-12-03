package inner

import (
	"bytes"
	"io"
)

func EncodeQ4Result(h Header, counts []WordCount, sender int) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+2*uint32Size), OpQ4Result, h)
	msg = appendUint32(msg, uint32(sender))
	return appendCounts(msg, counts)
}

func DecodeQ4Result(data []byte) (Header, []WordCount, int, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpQ4Result)
	if err != nil {
		return Header{}, nil, 0, err
	}
	sender, err := readUint32(r)
	if err != nil {
		return Header{}, nil, 0, err
	}
	counts, err := readCounts(r)
	if err != nil {
		return Header{}, nil, 0, err
	}
	if r.Len() != 0 {
		return Header{}, nil, 0, io.ErrShortBuffer
	}
	return h, counts, int(sender), nil
}
