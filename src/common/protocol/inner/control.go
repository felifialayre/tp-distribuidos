package inner

import (
	"bytes"
	"io"
)

func EncodeEndOfRecords(h Header, sender int) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+uint32Size), OpEndOfRecords, h)
	return appendUint32(msg, uint32(sender))
}

func DecodeEndOfRecords(data []byte) (Header, int, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpEndOfRecords)
	if err != nil {
		return Header{}, 0, err
	}
	sender, err := readUint32(r)
	if err != nil {
		return Header{}, 0, err
	}
	if r.Len() != 0 {
		return Header{}, 0, io.ErrShortBuffer
	}
	return h, int(sender), nil
}

func EncodeClientDisconnect(h Header) []byte {
	return appendHeader(make([]byte, 0, headerSize(h)), OpClientDisconnect, h)
}

func DecodeClientDisconnect(data []byte) (Header, error) {
	r := bytes.NewReader(data)

	h, err := readHeader(r, OpClientDisconnect)
	if err != nil {
		return Header{}, err
	}
	if r.Len() != 0 {
		return Header{}, io.ErrShortBuffer
	}
	return h, nil
}
