package persistence

import (
	"bufio"
	"encoding/binary"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
)

const (
	walHeaderSize      = 8         // [largo 4B][crc32 4B]
	restoreReadBufSize = 64 * 1024 // en el restore lee de a bloques y no entrada por entrada
)

// WAL es un log en disco donde solo se agrega al final. Cada entrada va como [largo][crc32][datos]:
// si se cae la maquina escribiendo, la ultima entrada queda cortada o con basura y Restore la descarta.
type WAL struct {
	file *os.File
	err  error
}

// OpenWal recibe el path del archivo del WAL
func OpenWAL(path string) (*WAL, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	// O_RDWR: Abrir para leer y escribir
	// O_CREATE: Si el archivo no existe lo crea
	// O_APPEND: cada write va al final, aunque Restore haya truncado o movido el offset para leer
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	// si el archivo es nuevo tiene que bajar a disco la metadata del directorio
	if err := syncDir(dir); err != nil {
		file.Close()
		return nil, err
	}
	return &WAL{file: file}, nil
}

// OpenAndRestore abre el wal y reaplica sus entradas con apply. Es lo que hace cada nodo al arrancar,
// antes de consumir. Si falla el restore cierra el archivo
func OpenAndRestore(path string, apply func([]byte) error) (*WAL, error) {
	wal, err := OpenWAL(path)
	if err != nil {
		return nil, err
	}
	if err := wal.Restore(apply); err != nil {
		wal.Close()
		return nil, err
	}
	return wal, nil
}

// Restore lee todas las entradas desde el principio y le pasa cada una a apply, que la aplica al estado en memoria
// Se llama una vez al arrancar, antes del primer Append.
// Si la ultima entrada quedo cortada o con basura, corta el archivo ahi
func (w *WAL) Restore(apply func([]byte) error) error {
	info, err := w.file.Stat()
	if err != nil {
		return err
	}
	size := info.Size()

	// recien abierto el offset de lectura esta en 0, por eso Restore va antes de cualquier Append
	reader := bufio.NewReaderSize(w.file, restoreReadBufSize)
	header := make([]byte, walHeaderSize)
	var offset int64 // hasta donde llegan las entradas validas
	entries := 0
	for size-offset >= walHeaderSize {
		if _, err := io.ReadFull(reader, header); err != nil {
			return err
		}
		length := int64(binary.BigEndian.Uint32(header))
		crc := binary.BigEndian.Uint32(header[4:])
		if size-offset-walHeaderSize < length {
			break // entrada cortada, se cayo escribiendo y quedo incompleto
		}
		data := make([]byte, length)
		if _, err := io.ReadFull(reader, data); err != nil {
			return err
		}
		if crc32.ChecksumIEEE(data) != crc {
			break // se cayo escribiendo y quedo basura
		}
		if err := apply(data); err != nil {
			return err
		}
		offset += walHeaderSize + length
		entries++
	}

	// si quedo basura al final hay que cortarla antes de escribir, si no las entradas nuevas
	// quedan despues de la basura y el proximo Restore frena antes y nunca las lee
	if offset < size {
		slog.Warn("Truncating corrupted wal tail", "valid", offset, "size", size)
		if err := w.file.Truncate(offset); err != nil { // cambia el tam del archivo, o sea borra por fuera de eso
			return err
		}
		if err := w.file.Sync(); err != nil {
			return err
		}
	}
	slog.Info("Wal restored", "entries", entries)
	return nil
}

// Append agrega una entrada con un write al archivo. No hace fsync, queda en el buffer del kernel
// (que la puede ir bajando a disco cuando quiera), asi que no se puede ackear nada
// que dependa de esta entrada antes de eso
func (w *WAL) Append(entry []byte) error {
	if w.err != nil {
		return w.err
	}
	// header y datos en un solo write
	buf := make([]byte, walHeaderSize+len(entry))
	binary.BigEndian.PutUint32(buf, uint32(len(entry)))
	binary.BigEndian.PutUint32(buf[4:], crc32.ChecksumIEEE(entry))
	copy(buf[walHeaderSize:], entry)
	if _, err := w.file.Write(buf); err != nil {
		w.err = err
		return err
	}
	return nil
}

// Sync hace fsync. Cuando vuelve sin error todo lo appendeado sobrevive a una caida y recien ahi se puede ackear
func (w *WAL) Sync() error {
	if w.err != nil {
		return w.err
	}
	if err := w.file.Sync(); err != nil {
		w.err = err
		return err
	}
	return nil
}

// fsync del directorio: el nombre del wal esta en la tabla del directorio, que tambien tiene que bajar a disco.
// sin esto, si el archivo es nuevo y se cae la maquina, el wal puede desaparecer aunque se le haya hecho fsync
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (w *WAL) Close() error {
	return w.file.Close()
}
