package external

import (
	"encoding/binary"
	"errors"
	"tp-distribuidos/common/parquetrow"
	"tp-distribuidos/common/socket"
	"tp-distribuidos/common/units"
)

type MsgType uint32

const (
	EndOfRecords MsgType = iota
	Batch
	ResultBatch
	EndOfResults
)

// Query identifica a que consulta pertenece un resultado
type Query uint32

const (
	Q1 Query = iota + 1
	Q2
	Q3
	Q4
	Q5
)

const (
	uint32Size   = 4
	MaxBatchRows = 100000
	MaxBatchSize = 256 * units.MiB

	// tope de un batch de resultados (gateway -> cliente)
	MaxResultBatchSize = 256 * units.MiB
	maxResultFields    = 64
)

var (
	ErrFieldTooLarge  = parquetrow.ErrFieldTooLarge
	ErrBatchTooLarge  = errors.New("external: batch too large")
	ErrBadBatch       = errors.New("external: batch size does not match its rows")
	ErrResultTooLarge = errors.New("external: too many result fields")
)

type Protocol struct {
	socket *socket.Socket
}

func NewProtocol(s *socket.Socket) *Protocol {
	return &Protocol{socket: s}
}

func (p *Protocol) writeMsgType(msgType MsgType) error {
	msg := binary.BigEndian.AppendUint32(nil, uint32(msgType))
	return p.socket.Send(msg)
}

func (p *Protocol) ReadMsgType() (MsgType, error) {
	value, err := p.readUint32()
	if err != nil {
		return 0, err
	}
	return MsgType(value), nil
}

func (p *Protocol) readUint32() (uint32, error) {
	var buf [uint32Size]byte
	if err := p.socket.Receive(buf[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(buf[:]), nil
}

func (p *Protocol) Close() error {
	return p.socket.Close()
}
