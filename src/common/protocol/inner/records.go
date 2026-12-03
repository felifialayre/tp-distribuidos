package inner

import (
	"bytes"
	"io"
)

// gateway -> filters (workers)

// son las columnas necesarias para las queries, ya sin el formato del parquet
type Record struct {
	Name         string
	URL          string
	InLanguage   string
	DateCreated  string
	DateModified string
	SectionNames []string
	ImageURL     string
	Abstract     string
}

func (r *Record) fields() []*string {
	return []*string{&r.Name, &r.URL, &r.InLanguage, &r.DateCreated, &r.DateModified, &r.ImageURL, &r.Abstract}
}

// Van en batch, cada una con su header (el Seq es por fila)
type ClientRecord struct {
	Header Header
	Record Record
}

// EncodeRecords arma un solo mensaje con varias filas (todas van a la misma replica del filter).
// Formato:
//
//	uint8 opcode
//	uint32 cantidad de filas
//	por fila: ClientID, GatewayID, uint64 Seq, Name, URL, InLanguage, DateCreated, DateModified,
//	ImageURL, Abstract, uint32 cantidad de SectionNames + cada una
func EncodeRecords(batch []ClientRecord) []byte {
	msg := append(make([]byte, 0, opcodeSize+uint32Size), byte(OpRecords))
	msg = appendUint32(msg, uint32(len(batch)))
	for _, rec := range batch {
		msg = appendItemHeader(msg, rec.Header)
		for _, field := range rec.Record.fields() {
			msg = appendString(msg, *field)
		}
		msg = appendStrings(msg, rec.Record.SectionNames)
	}
	return msg
}

// ClientRecordSize es lo que ocupa una fila encodeada, sirve para cortar los batches por tamano
func ClientRecordSize(rec ClientRecord) int {
	size := itemHeaderSize(rec.Header) + uint32Size
	for _, field := range rec.Record.fields() {
		size += stringPrefixSize + len(*field)
	}
	for _, name := range rec.Record.SectionNames {
		size += stringPrefixSize + len(name)
	}
	return size
}

func DecodeRecords(data []byte) ([]ClientRecord, error) {
	r := bytes.NewReader(data)

	n, err := readBatchStart(r, OpRecords)
	if err != nil {
		return nil, err
	}
	if int64(n)*minClientRecordSize > int64(r.Len()) {
		return nil, io.ErrUnexpectedEOF
	}
	batch := make([]ClientRecord, 0, n)
	for range n {
		var rec ClientRecord
		if rec.Header, err = readItemHeader(r); err != nil {
			return nil, err
		}
		for _, field := range rec.Record.fields() {
			if *field, err = readString(r); err != nil {
				return nil, err
			}
		}
		if rec.Record.SectionNames, err = readStrings(r); err != nil {
			return nil, err
		}
		batch = append(batch, rec)
	}
	if r.Len() != 0 {
		return nil, io.ErrShortBuffer
	}
	return batch, nil
}
