// Package storage da el almacenamiento durable de un nodo: log y estado estable
// de Raft sobre bbolt, y snapshots en disco.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// ErrCorruptLog indica que un registro del log no coincide con su checksum.
var ErrCorruptLog = errors.New("storage: registro de log corrupto")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Logs implementa raft.LogStore y raft.StableStore sobre bbolt. Cada registro
// del log se guarda con un CRC32C de su índice, término, tipo y datos, en
// Log.Extensions. Raft no interpreta ese campo, así que es un hueco libre para
// el middleware. Los términos y votos van por el StableStore de raft-boltdb.
type Logs struct {
	*raftboltdb.BoltStore
}

// OpenLogs abre o crea el fichero de bbolt del log en dir.
func OpenLogs(path string) (*Logs, error) {
	bs, err := raftboltdb.NewBoltStore(path)
	if err != nil {
		return nil, err
	}
	return &Logs{BoltStore: bs}, nil
}

// checksum calcula el CRC32C de los campos que definen el registro.
func checksum(l *raft.Log) uint32 {
	h := crc32.New(crcTable)
	var hdr [17]byte
	binary.BigEndian.PutUint64(hdr[0:8], l.Index)
	binary.BigEndian.PutUint64(hdr[8:16], l.Term)
	hdr[16] = byte(l.Type)
	h.Write(hdr[:])
	h.Write(l.Data)
	return h.Sum32()
}

// StoreLogs guarda los registros con su checksum. No modifica los originales.
func (l *Logs) StoreLogs(logs []*raft.Log) error {
	out := make([]*raft.Log, len(logs))
	for i, lg := range logs {
		c := *lg
		c.Extensions = binary.BigEndian.AppendUint32(nil, checksum(lg))
		out[i] = &c
	}
	return l.BoltStore.StoreLogs(out)
}

// StoreLog guarda un único registro con su checksum.
func (l *Logs) StoreLog(log *raft.Log) error {
	return l.StoreLogs([]*raft.Log{log})
}

// GetLog lee un registro y verifica su checksum. Devuelve ErrCorruptLog si no
// coincide. Extensions vuelve a nil para que raft vea el registro original.
func (l *Logs) GetLog(idx uint64, log *raft.Log) error {
	if err := l.BoltStore.GetLog(idx, log); err != nil {
		return err
	}
	ext := log.Extensions
	if len(ext) != 4 || binary.BigEndian.Uint32(ext) != checksum(log) {
		return fmt.Errorf("%w: índice %d", ErrCorruptLog, idx)
	}
	log.Extensions = nil
	return nil
}
