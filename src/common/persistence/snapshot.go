package persistence

import (
	"encoding/binary"
	"errors"
	"log/slog"
	"os"
	"path/filepath"

	"tp-distribuidos/common/units"
)

const (
	snapshotFile         = "snapshot"
	snapshotHeaderSize   = 8              // [generacion del wal que sigue 8B]
	DefaultSnapshotBytes = 32 * units.MiB // si el nodo no dice otra cosa, snapshot cada 32MB de wal
)

// Snapshots le dice al WAL como pasar el estado del nodo a bytes y de vuelta. Con esto el wal no
// crece sin techo: cuando pasa de MaxBytes se guarda el estado entero y se arranca un wal vacio.
// Los clientes que el nodo ya borro de memoria no estan en el snapshot, asi que desaparecen del disco
type Snapshots struct {
	Encode   func() []byte      // el estado actual en bytes
	Load     func([]byte) error // carga en memoria un estado que devolvio Encode
	MaxBytes int64              // 0: DefaultSnapshotBytes
}

// WriteAtomic reemplaza el archivo entero o no lo toca: siempre queda la version vieja o la nueva completa
func WriteAtomic(path string, data []byte) error {
	tmp := path + ".tmp"     // el rename solo es atomico dentro del mismo filesystem
	f, err := os.Create(tmp) // si quedo un tmp de una caida anterior lo pisa
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	// bajar a disco el contenido antes del rename
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// el rename es atomico
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	// sin esto el rename puede no estar en disco, y si despues se borra el wal se pierde la info
	return syncDir(filepath.Dir(path))
}

// ReadFile devuelve nil si el archivo todavia no existe (primer arranque)
func ReadFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return data, err
}

// loadSnapshot carga el ultimo snapshot y deja en gen el wal que hay que reaplicar despues
func (w *WAL) loadSnapshot() error {
	data, err := ReadFile(filepath.Join(w.dir, snapshotFile))
	if err != nil || data == nil {
		return err // si no hay snapshot es el primer arranque: estado vacio y wal.0
	}
	if len(data) < snapshotHeaderSize {
		return errors.New("corrupted snapshot") // no deberia pasar: se escribe con WriteAtomic
	}
	w.gen = binary.BigEndian.Uint64(data)
	if err := w.snapshots.Load(data[snapshotHeaderSize:]); err != nil {
		return err
	}
	slog.Info("Snapshot loaded", "gen", w.gen, "bytes", len(data))
	return nil
}

// snapshot guarda el estado y arranca un wal vacio. El snapshot dice que wal sigue, asi que si se cae
// en cualquier punto el restore sabe desde donde reaplicar sin aplicar nada dos veces:
//  1. snapshot con gen+1 (atomico): si se cae antes queda el snapshot viejo y wal.<gen> entero
//  2. crear wal.<gen+1> vacio: si se cae antes el restore lo crea
//  3. borrar wal.<gen>: si se cae antes el restore lo borra
func (w *WAL) snapshot() error {
	next := w.gen + 1
	state := w.snapshots.Encode()
	data := make([]byte, snapshotHeaderSize, snapshotHeaderSize+len(state))
	binary.BigEndian.PutUint64(data, next)
	data = append(data, state...)
	if err := WriteAtomic(filepath.Join(w.dir, snapshotFile), data); err != nil {
		return err
	}
	file, err := openFile(w.walPath(next))
	if err != nil {
		return err
	}
	old, oldGen := w.file, w.gen
	w.file, w.gen, w.written = file, next, 0
	old.Close()
	if err := os.Remove(w.walPath(oldGen)); err != nil {
		return err
	}
	if err := syncDir(w.dir); err != nil {
		return err
	}
	slog.Info("Snapshot taken", "gen", next, "bytes", len(data))
	return nil
}

// removeOldWals borra los wal.<n> que no son el actual
func (w *WAL) removeOldWals() error {
	paths, err := filepath.Glob(filepath.Join(w.dir, walFilePrefix+"*"))
	if err != nil {
		return err
	}
	removed := false
	for _, path := range paths {
		if path == w.walPath(w.gen) {
			continue
		}
		if err := os.Remove(path); err != nil {
			return err
		}
		removed = true
	}
	if !removed {
		return nil
	}
	return syncDir(w.dir)
}
