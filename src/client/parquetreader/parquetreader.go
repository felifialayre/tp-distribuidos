package parquetreader

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/parquet-go/parquet-go"

	"tp-distribuidos/common/parquetrow"
)

type Reader struct {
	file    *os.File
	reader  *parquet.Reader
	columns []string
}

func Open(path string) (*Reader, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("parquetreader: open %s: %w", path, err)
	}

	stat, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("parquetreader: stat %s: %w", path, err)
	}

	// parquet.OpenFile maneja todos los problemas de parquet (con la metadata al final)
	// lo deja en un formato de Go mucho mas manejable
	pf, err := parquet.OpenFile(file, stat.Size())
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("parquetreader: parse %s: %w", path, err)
	}

	fields := pf.Schema().Fields()
	columns := make([]string, len(fields))
	have := make(map[string]bool, len(fields))
	for i, field := range fields {
		columns[i] = field.Name()
		have[field.Name()] = true
	}

	for _, name := range parquetrow.ParquetColumns {
		if !have[name] {
			file.Close()
			return nil, fmt.Errorf("parquetreader: %s: missing column %q", path, name)
		}
	}

	return &Reader{
		file:    file,
		reader:  parquet.NewReader(pf),
		columns: columns,
	}, nil
}

func (r *Reader) NumRows() int64 {
	return r.reader.NumRows()
}

func (r *Reader) Next() (*parquetrow.ParquetRow, error) {
	record := make(map[string]any, len(r.columns))
	if err := r.reader.Read(&record); err != nil {
		return nil, err
	}
	return decodeRow(record)
}

// decodeRow arma la fila a partir del registro leido del parquet
func decodeRow(record map[string]any) (*parquetrow.ParquetRow, error) {
	d := &rowDecoder{record: record}

	// sections ya viene como texto JSON en el parquet
	sections, err := parseSections(d.text("sections"))
	if err != nil {
		d.fail(fmt.Errorf("parquetreader: column \"sections\": %w", err))
	}

	identifier, ok := record["identifier"].(int64)
	if !ok {
		return nil, fmt.Errorf("parquetreader: column \"identifier\": unexpected type %T", record["identifier"])
	}

	row := &parquetrow.ParquetRow{
		Abstract:           d.text("abstract"),
		AdditionalEntities: d.text("additional_entities"),
		DateCreated:        d.date("date_created"),
		DateModified:       d.date("date_modified"),
		Description:        d.text("description"),
		Event:              d.text("event"),
		Identifier:         identifier,
		Image: parquetrow.Image{
			ContentURL: d.groupText("image", "content_url"),
			Height:     d.groupInt("image", "height"),
			Width:      d.groupInt("image", "width"),
		},
		InLanguage: parquetrow.Language{Identifier: d.groupText("in_language", "identifier")},
		Infoboxes:  d.text("infoboxes"),
		IsPartOf:   d.text("is_part_of"),
		License:    d.text("license"),
		MainEntity: d.text("main_entity"),
		Name:       d.text("name"),
		References: d.text("references"),
		Sections:   sections,
		Tables:     d.text("tables"),
		URL:        d.text("url"),
		Version:    d.text("version"),
	}
	if d.firstErr != nil {
		return nil, d.firstErr
	}
	return row, nil
}

// rowDecoder lee columnas de un registro. Guarda el primer error y desde ahi devuelve valores cero,
// asi armar la fila no necesita chequear el error de cada columna.
type rowDecoder struct {
	record   map[string]any
	firstErr error
}

func (d *rowDecoder) fail(err error) {
	if d.firstErr == nil {
		d.firstErr = err
	}
}

func (d *rowDecoder) text(name string) string {
	value, err := toString(d.record[name])
	if err != nil {
		d.fail(fmt.Errorf("parquetreader: column %q: %w", name, err))
	}
	return value
}

// group devuelve los campos de una columna que es grupo (nil si la columna es nula)
func (d *rowDecoder) group(name string) map[string]any {
	fields, _ := d.record[name].(map[string]any)
	return fields
}

func (d *rowDecoder) groupText(name, field string) string {
	value, err := toString(d.group(name)[field])
	if err != nil {
		d.fail(fmt.Errorf("parquetreader: column %q.%q: %w", name, field, err))
	}
	return value
}

func (d *rowDecoder) groupInt(name, field string) int64 {
	switch v := d.group(name)[field].(type) {
	case nil:
		return 0
	case int64:
		return v
	default:
		d.fail(fmt.Errorf("parquetreader: column %q.%q: unexpected type %T", name, field, v))
		return 0
	}
}

func (d *rowDecoder) date(name string) string {
	switch v := d.record[name].(type) {
	case nil:
		return ""
	case int64:
		return time.UnixMilli(v).UTC().Format(parquetrow.DateLayout)
	default:
		d.fail(fmt.Errorf("parquetreader: column %q: unexpected type %T", name, v))
		return ""
	}
}

func (r *Reader) Close() error {
	_ = r.reader.Close()
	return r.file.Close()
}

func toString(value any) (string, error) {
	switch v := value.(type) {
	case nil:
		return "", nil
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano), nil
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			return "", err
		}
		return string(encoded), nil
	}
}

// parseSections separa las secciones de primer nivel, lo anidado (has_parts) queda en JSON
func parseSections(text string) ([]parquetrow.Section, error) {
	if text == "" {
		return nil, nil
	}
	var parsed []struct {
		Type     string          `json:"type"`
		Name     string          `json:"name"`
		HasParts json.RawMessage `json:"has_parts"`
	}
	if err := json.Unmarshal([]byte(text), &parsed); err != nil {
		return nil, err
	}
	sections := make([]parquetrow.Section, 0, len(parsed))
	for _, section := range parsed {
		sections = append(sections, parquetrow.Section{
			Type:     section.Type,
			Name:     section.Name,
			HasParts: string(section.HasParts),
		})
	}
	return sections, nil
}
