package storage

import (
	"io"
	"os"
	"path/filepath"

	"github.com/hashicorp/raft"
)

// SnapshotsRetain es el número de snapshots que se conservan en disco.
const SnapshotsRetain = 2

// Dir es el directorio de datos de un nodo: raft.db (log y estado estable),
// snapshots/ (snapshots con CRC64 de raft) y blobs/ (payloads por SHA-256).
type Dir struct {
	Logs      *Logs
	Snapshots raft.SnapshotStore
	Blobs     *Blobs
}

// Open abre o crea el directorio de datos. Los blobs se cifran con s.
func Open(dir string, s *Sealer) (*Dir, error) {
	if s == nil {
		return nil, ErrNoSealer
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	logs, err := OpenLogs(filepath.Join(dir, "raft.db"))
	if err != nil {
		return nil, err
	}
	// raft crea su subdirectorio snapshots/ dentro de dir.
	snaps, err := raft.NewFileSnapshotStore(dir, SnapshotsRetain, io.Discard)
	if err != nil {
		logs.Close()
		return nil, err
	}
	blobs, err := OpenBlobs(filepath.Join(dir, "blobs"), s)
	if err != nil {
		logs.Close()
		return nil, err
	}
	return &Dir{Logs: logs, Snapshots: snaps, Blobs: blobs}, nil
}

// Close cierra el log. Los snapshots no requieren cierre.
func (d *Dir) Close() error {
	return d.Logs.Close()
}
