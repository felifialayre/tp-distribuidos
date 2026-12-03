package persistence

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"tp-distribuidos/common/units"
)

const (
	walHeaderSize      = 8              // [largo 4B][crc32 4B]
	restoreReadBufSize = 64 * units.KiB // en el restore lee de a bloques y no entrada por entrada
)

// los wal se llaman wal.<generacion>. El prefijo lo usan tambien los que buscan los wal viejos para borrarlos
const walFilePrefix = "wal."

// permisos de los directorios y archivos que el wal crea en disco
const (
	dirPerm  = 0o755
	filePerm = 0o644
)

// WAL es un log en disco donde solo se agrega al final. Cada entrada va como [largo][crc32][datos]:
// si se cae la maquina escribiendo, la ultima entrada queda cortada o con basura y Restore la descarta.
// En el directorio estan el snapshot (si hay) y wal.<gen>, con las entradas posteriores al snapshot
type WAL struct {
	dir       string
	file      *os.File
	gen       uint64
	written   int64 // bytes en wal.<gen>, para saber cuando tomar el snapshot
	snapshots *Snapshots
	err       error
}

// OpenAndRestore carga el snapshot (si hay) y reaplica con apply las entradas del wal que vienen despues.
// Es lo que hace cada nodo al arrancar, antes de consumir. snapshots puede ser nil: el wal crece sin techo
func OpenAndRestore(dir string, apply func([]byte) error, snapshots *Snapshots) (*WAL, error) {
	if err := os.MkdirAll(dir, dirPerm); err != nil {
		return nil, err
	}
	w := &WAL{dir: dir, snapshots: snapshots}
	if snapshots != nil {
		if snapshots.MaxBytes == 0 {
			snapshots.MaxBytes = DefaultSnapshotBytes
		}
		if err := w.loadSnapshot(); err != nil {
			return nil, err
		}
	}
	file, err := openFile(w.walPath(w.gen))
	if err != nil {
		return nil, err
	}
	w.file = file
	if err := w.restore(apply); err != nil {
		file.Close()
		return nil, err
	}
	// si se cayo tomando un snapshot pudo quedar el wal anterior: ya esta todo en el snapshot
	if err := w.removeOldWals(); err != nil {
		file.Close()
		return nil, err
	}
	return w, nil
}

func openFile(path string) (*os.File, error) {
	// O_RDWR: Abrir para leer y escribir
	// O_CREATE: Si el archivo no existe lo crea
	// O_APPEND: cada write va al final, aunque Restore haya truncado o movido el offset para leer
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, filePerm)
	if err != nil {
		return nil, err
	}
	// si el archivo es nuevo tiene que bajar a disco la metadata del directorio
	if err := syncDir(filepath.Dir(path)); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func (w *WAL) walPath(gen uint64) string {
	return filepath.Join(w.dir, fmt.Sprintf(walFilePrefix+"%d", gen))
}

// restore lee todas las entradas desde el principio y le pasa cada una a apply, que la aplica al estado en memoria
// Si la ultima entrada quedo cortada o con basura, corta el archivo ahi
func (w *WAL) restore(apply func([]byte) error) error {
	info, err := w.file.Stat()
	if err != nil {
		return err
	}
	size := info.Size()

	// recien abierto el offset de lectura esta en 0, por eso restore va antes de cualquier Append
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
	// quedan despues de la basura y el proximo restore frena antes y nunca las lee
	if offset < size {
		slog.Warn("Truncating corrupted wal tail", "valid", offset, "size", size)
		if err := w.file.Truncate(offset); err != nil { // cambia el tam del archivo, o sea borra por fuera de eso
			return err
		}
		if err := w.file.Sync(); err != nil {
			return err
		}
	}
	w.written = offset
	slog.Info("Wal restored", "gen", w.gen, "entries", entries)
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
	w.written += int64(len(buf))
	return nil
}

// Sync hace fsync. Cuando vuelve sin error todo lo appendeado sobrevive a una caida y recien ahi se puede ackear.
// Si el wal paso de MaxBytes toma el snapshot aca: en todos los nodos, cuando se llama a Sync el estado en memoria
// refleja justo lo que esta en el wal (se aplica y se loggea antes de ackear), asi que es el momento seguro
func (w *WAL) Sync() error {
	if w.err != nil {
		return w.err
	}
	if err := w.file.Sync(); err != nil {
		w.err = err
		return err
	}
	if w.snapshots != nil && w.written >= w.snapshots.MaxBytes {
		if err := w.snapshot(); err != nil {
			w.err = err
			return err
		}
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
