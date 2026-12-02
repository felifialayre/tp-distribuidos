package inner

import (
	"bytes"
	"errors"
	"io"
)

// tipo de mensaje
type Opcode uint8

const (
	OpRecords Opcode = iota + 1
	OpEndOfRecords
	OpQ1Results
	OpEndOfResults
	OpAbstracts
	OpBiography
	OpLangWordGroups
	OpQ3Results
	OpWords
	OpWordCounts
	OpQ4Result
	OpQ5Articles
	OpPartialAverage
	OpAverage
	OpQ5Result
	OpQ2Result
	OpClientDisconnect
)

var ErrUnexpectedOpcode = errors.New("inner: unexpected opcode")

type Header struct {
	ClientID  string
	GatewayID string
	// Seq es el numero de la fila del cliente que origino el mensaje. Lo asigna el
	// clientHandler del gateway una sola vez.
	Seq uint64
}

// Formato mensajes:
//		uint8 opcode
//		uint32 largo + ClientID
//		uint32 largo +  GatewayID
//		uint64 Seq
//		body (encode/decode)

func ReadOpcode(data []byte) (Opcode, error) {
	if len(data) == 0 {
		return 0, io.ErrUnexpectedEOF
	}
	return Opcode(data[0]), nil
}

func headerSize(h Header) int {
	return 1 + 2*4 + len(h.ClientID) + len(h.GatewayID) + 8
}

func appendHeader(buf []byte, op Opcode, h Header) []byte {
	buf = append(buf, byte(op))
	buf = appendString(buf, h.ClientID)
	buf = appendString(buf, h.GatewayID)
	return appendUint64(buf, h.Seq)
}

// readHeader lee el opcode y verifica que sea el esperado antes de leer el Header
func readHeader(r *bytes.Reader, expected Opcode) (Header, error) {
	op, err := r.ReadByte()
	if err != nil {
		return Header{}, io.ErrUnexpectedEOF
	}
	if Opcode(op) != expected {
		return Header{}, ErrUnexpectedOpcode
	}

	clientID, err := readString(r)
	if err != nil {
		return Header{}, err
	}
	gatewayID, err := readString(r)
	if err != nil {
		return Header{}, err
	}
	seq, err := readUint64(r)
	if err != nil {
		return Header{}, err
	}
	return Header{ClientID: clientID, GatewayID: gatewayID, Seq: seq}, nil
}

// en los mensajes en batch cada item lleva su header, sin el opcode (va uno solo al principio)

func itemHeaderSize(h Header) int {
	return 2*4 + len(h.ClientID) + len(h.GatewayID) + 8
}

func appendItemHeader(buf []byte, h Header) []byte {
	buf = appendString(buf, h.ClientID)
	buf = appendString(buf, h.GatewayID)
	return appendUint64(buf, h.Seq)
}

func readItemHeader(r *bytes.Reader) (Header, error) {
	var h Header
	var err error
	if h.ClientID, err = readString(r); err != nil {
		return Header{}, err
	}
	if h.GatewayID, err = readString(r); err != nil {
		return Header{}, err
	}
	if h.Seq, err = readUint64(r); err != nil {
		return Header{}, err
	}
	return h, nil
}

// readBatchStart lee el opcode, verifica que sea el esperado y devuelve la cantidad de items
func readBatchStart(r *bytes.Reader, expected Opcode) (uint32, error) {
	op, err := r.ReadByte()
	if err != nil {
		return 0, io.ErrUnexpectedEOF
	}
	if Opcode(op) != expected {
		return 0, ErrUnexpectedOpcode
	}
	return readUint32(r)
}

// Lo usan todos los nodos para propagar el fin hacia adelante

func EncodeEndOfRecords(h Header, sender int) []byte {
	msg := appendHeader(make([]byte, 0, headerSize(h)+4), OpEndOfRecords, h)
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
