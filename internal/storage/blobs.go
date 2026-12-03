package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// ErrBlobNotFound indica que el blob no está en este nodo.
var ErrBlobNotFound = errors.New("storage: blob no encontrado")

// ErrChecksumMismatch indica que el contenido no coincide con el SHA-256 esperado.
var ErrChecksumMismatch = errors.New("storage: checksum no coincide")

// Blobs guarda payloads direccionados por SHA-256 en blobs/<aa>/<sha256>.
// Cada escritura es atómica y durable: fichero temporal, fsync, rename y fsync
// del directorio. Los payloads no entran en el log de Raft (D-06).
type Blobs struct {
	dir    string
	sealer *Sealer
}

// OpenBlobs abre o crea el almacén de blobs. Todo blob se guarda cifrado con s:
// no hay modo en claro.
func OpenBlobs(dir string, s *Sealer) (*Blobs, error) {
	if s == nil {
		return nil, ErrNoSealer
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &Blobs{dir: dir, sealer: s}, nil
}

// ValidSHA indica si s es un SHA-256 en hexadecimal minúsculas. Se valida antes de
// usarlo como nombre de fichero, para descartar rutas como "../".
func ValidSHA(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// Sum devuelve el SHA-256 hexadecimal de data.
func Sum(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func (b *Blobs) path(sha string) string {
	return filepath.Join(b.dir, sha[:2], sha)
}

// Put guarda data y devuelve su SHA-256.
func (b *Blobs) Put(data []byte) (string, error) {
	sha := Sum(data)
	return sha, b.write(sha, data)
}

// PutVerified guarda data solo si su SHA-256 coincide con sha.
func (b *Blobs) PutVerified(sha string, data []byte) error {
	if !ValidSHA(sha) {
		return fmt.Errorf("storage: SHA-256 inválido %q", sha)
	}
	if Sum(data) != sha {
		return ErrChecksumMismatch
	}
	return b.write(sha, data)
}

func (b *Blobs) write(sha string, payload []byte) error {
	final := b.path(sha)
	if _, err := os.Stat(final); err == nil {
		return nil // ya existe con este contenido direccionado
	}
	data, err := b.sealer.Seal(sha, payload)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(final), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // no hace nada si el rename tuvo éxito
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), final); err != nil {
		return err
	}
	return syncDir(filepath.Dir(final))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Get lee un blob y verifica su checksum antes de devolverlo.
func (b *Blobs) Get(sha string) ([]byte, error) {
	if !ValidSHA(sha) {
		return nil, fmt.Errorf("storage: SHA-256 inválido %q", sha)
	}
	raw, err := os.ReadFile(b.path(sha))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrBlobNotFound
	}
	if err != nil {
		return nil, err
	}
	data, err := b.sealer.Open(sha, raw)
	if err != nil {
		return nil, err
	}
	if Sum(data) != sha {
		return nil, ErrChecksumMismatch
	}
	return data, nil
}

// Has indica si el blob existe en este nodo.
func (b *Blobs) Has(sha string) bool {
	if !ValidSHA(sha) {
		return false
	}
	_, err := os.Stat(b.path(sha))
	return err == nil
}

// GC elimina los blobs con modificación anterior a olderThan que referenced
// no reconoce. Devuelve cuántos eliminó. El periodo de gracia evita borrar un
// blob cuyo trabajo aún no ha llegado a esta réplica.
func (b *Blobs) GC(referenced func(sha string) bool, olderThan time.Time) (int, error) {
	var removed int
	err := filepath.WalkDir(b.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		sha := d.Name()
		if !ValidSHA(sha) {
			return nil // temporales u otros ficheros no son blobs
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.ModTime().Before(olderThan) || referenced(sha) {
			return nil
		}
		if err := os.Remove(p); err != nil {
			return err
		}
		removed++
		return nil
	})
	return removed, err
}

// Size devuelve los bytes que ocupan los blobs en disco (cifrados). Recorre el
// directorio: es caro con muchos blobs, así que se llama al consultar métricas.
func (b *Blobs) Size() (int64, error) {
	var total int64
	err := filepath.WalkDir(b.dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	return total, err
}
