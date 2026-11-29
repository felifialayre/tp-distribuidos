package inner

import (
	"bytes"
	"io"
)

// stopwords filter -> join

// LangWordGroup son las palabras de un abstract de un cliente e idioma que van a una misma replica del join
type LangWordGroup struct {
	Header Header
	Lang   string
	Words  []string
}

// EncodeLangWordGroups arma un solo mensaje con grupos de varios clientes e idiomas (todos van a la
// misma replica del join). Cada grupo lleva su header, si hay varios del mismo cliente se repite.
// Formato:
//
//	uint8 opcode
//	uint32 cantidad de grupos
//	por grupo: ClientID, GatewayID, uint64 Seq, Lang, uint32 cantidad + palabras
func EncodeLangWordGroups(groups []LangWordGroup) []byte {
	msg := append(make([]byte, 0, 5), byte(OpLangWordGroups))
	msg = appendUint32(msg, uint32(len(groups)))
	for _, g := range groups {
		msg = appendString(msg, g.Header.ClientID)
		msg = appendString(msg, g.Header.GatewayID)
		msg = appendUint64(msg, g.Header.Seq)
		msg = appendString(msg, g.Lang)
		msg = appendStrings(msg, g.Words)
	}
	return msg
}

// LangWordGroupSize es lo que ocupa un grupo encodeado, sirve para cortar los batches por tamano
func LangWordGroupSize(g LangWordGroup) int {
	size := 4*4 + 8 + len(g.Header.ClientID) + len(g.Header.GatewayID) + len(g.Lang)
	for _, word := range g.Words {
		size += 4 + len(word)
	}
	return size
}

// DecodeLangWordGroups devuelve los grupos de un mensaje armado con EncodeLangWordGroups
func DecodeLangWordGroups(data []byte) ([]LangWordGroup, error) {
	r := bytes.NewReader(data)

	op, err := r.ReadByte()
	if err != nil {
		return nil, io.ErrUnexpectedEOF
	}
	if Opcode(op) != OpLangWordGroups {
		return nil, ErrUnexpectedOpcode
	}
	n, err := readUint32(r)
	if err != nil {
		return nil, err
	}
	if int64(n)*24 > int64(r.Len()) { // cada grupo ocupa al menos 4 largos de 4 bytes y el Seq
		return nil, io.ErrUnexpectedEOF
	}
	groups := make([]LangWordGroup, 0, n)
	for range n {
		var g LangWordGroup
		if g.Header.ClientID, err = readString(r); err != nil {
			return nil, err
		}
		if g.Header.GatewayID, err = readString(r); err != nil {
			return nil, err
		}
		if g.Header.Seq, err = readUint64(r); err != nil {
			return nil, err
		}
		if g.Lang, err = readString(r); err != nil {
			return nil, err
		}
		if g.Words, err = readStrings(r); err != nil {
			return nil, err
		}
		groups = append(groups, g)
	}
	if r.Len() != 0 {
		return nil, io.ErrShortBuffer
	}
	return groups, nil
}
