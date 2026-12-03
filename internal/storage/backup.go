package storage

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

// ErrNodeRunning indica que el directorio de datos lo tiene abierto un nodo en
// marcha. Una copia tomada con el nodo activo puede no ser consistente.
var ErrNodeRunning = errors.New("storage: el nodo está en marcha; páralo antes de copiar sus datos")

// Backup copia el directorio de datos de un nodo parado a dst. dst no debe existir.
// La copia incluye raft.db, snapshots/ y blobs/. No incluye el keyring de cifrado:
// es un fichero aparte (-key-file) que hay que guardar por separado, porque sin él
// los blobs copiados no se pueden leer.
func Backup(src, dst string) error {
	if err := checkStopped(src); err != nil {
		return err
	}
	return copyTree(src, dst)
}

// Restore copia un backup a un directorio de datos nuevo dst. dst no debe existir.
// Tras restaurar, el nodo debe arrancar con el mismo keyring y el mismo ID.
func Restore(backup, dst string) error {
	return copyTree(backup, dst)
}

// checkStopped comprueba que ningún proceso tiene abierto raft.db. bbolt usa un
// flock: una apertura de lectura con timeout corto falla si hay un escritor.
func checkStopped(dir string) error {
	path := filepath.Join(dir, "raft.db")
	if _, err := os.Stat(path); err != nil {
		return fmt.Errorf("storage: sin raft.db en %s: %w", dir, err)
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{ReadOnly: true, Timeout: 200 * time.Millisecond})
	if err != nil {
		return ErrNodeRunning
	}
	return db.Close()
}

// copyTree copia el árbol de src a dst, con fsync de cada fichero y del directorio.
func copyTree(src, dst string) error {
	if _, err := os.Stat(dst); err == nil {
		return fmt.Errorf("storage: %s ya existe; la copia no sobrescribe", dst)
	}
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("storage: %s no es un fichero regular", path)
		}
		return copyFile(path, target)
	})
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return syncDir(filepath.Dir(dst))
}
