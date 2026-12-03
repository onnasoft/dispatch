package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/cockroachdb/pebble"
	bolt "go.etcd.io/bbolt"
)

// op es una mutación dentro de una operación lógica atómica.
type op struct {
	key, val []byte
	del      bool
}

// store es la interfaz común. Apply es atómico y durable: devuelve solo cuando
// todas las mutaciones están confirmadas con fsync. Las dos implementaciones
// usan exactamente esa garantía, para que la comparación sea justa.
type store interface {
	Apply(ops []op) error
	Get(key []byte) ([]byte, bool, error)
	Scan(prefix []byte, fn func(k, v []byte) error) error
	Close() error
	// Extra devuelve métricas específicas del motor (compactación, freelist...).
	Extra() map[string]string
}

func openStore(engine, dir string) (store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	switch engine {
	case "bolt":
		return openBolt(dir)
	case "pebble":
		return openPebble(dir)
	}
	return nil, fmt.Errorf("motor desconocido %q", engine)
}

// ---- bbolt ----

const boltBucket = "d"

type boltStore struct{ db *bolt.DB }

func openBolt(dir string) (store, error) {
	db, err := bolt.Open(filepath.Join(dir, "data.db"), 0o600, &bolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(boltBucket))
		return err
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return &boltStore{db}, nil
}

// Apply: una transacción de bbolt. Su commit hace fsync (NoSync es false).
func (s *boltStore) Apply(ops []op) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(boltBucket))
		for _, o := range ops {
			var err error
			if o.del {
				err = b.Delete(o.key)
			} else {
				err = b.Put(o.key, o.val)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *boltStore) Get(key []byte) ([]byte, bool, error) {
	var out []byte
	found := false
	err := s.db.View(func(tx *bolt.Tx) error {
		if v := tx.Bucket([]byte(boltBucket)).Get(key); v != nil {
			out = append([]byte(nil), v...)
			found = true
		}
		return nil
	})
	return out, found, err
}

func (s *boltStore) Scan(prefix []byte, fn func(k, v []byte) error) error {
	return s.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket([]byte(boltBucket)).Cursor()
		for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			if err := fn(k, v); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *boltStore) Close() error { return s.db.Close() }

func (s *boltStore) Extra() map[string]string {
	st := s.db.Stats()
	return map[string]string{
		"bolt_free_pages":    strconv.Itoa(st.FreePageN),
		"bolt_pending_pages": strconv.Itoa(st.PendingPageN),
		"bolt_free_bytes":    strconv.Itoa(st.FreeAlloc),
		"bolt_freelist_size": strconv.Itoa(st.FreelistInuse),
	}
}

// ---- pebble ----

type pebbleStore struct{ db *pebble.DB }

func openPebble(dir string) (store, error) {
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		return nil, err
	}
	return &pebbleStore{db}, nil
}

// Apply: un batch confirmado con pebble.Sync (fsync del WAL antes de devolver).
func (s *pebbleStore) Apply(ops []op) error {
	b := s.db.NewBatch()
	defer b.Close()
	for _, o := range ops {
		var err error
		if o.del {
			err = b.Delete(o.key, nil)
		} else {
			err = b.Set(o.key, o.val, nil)
		}
		if err != nil {
			return err
		}
	}
	return b.Commit(pebble.Sync)
}

func (s *pebbleStore) Get(key []byte) ([]byte, bool, error) {
	v, closer, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	out := append([]byte(nil), v...)
	closer.Close()
	return out, true, nil
}

func prefixEnd(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	end[len(end)-1]++
	return end
}

func (s *pebbleStore) Scan(prefix []byte, fn func(k, v []byte) error) error {
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	if err != nil {
		return err
	}
	defer it.Close()
	for it.First(); it.Valid(); it.Next() {
		if err := fn(it.Key(), it.Value()); err != nil {
			return err
		}
	}
	return it.Error()
}

func (s *pebbleStore) Close() error { return s.db.Close() }

func (s *pebbleStore) Extra() map[string]string {
	m := s.db.Metrics()
	return map[string]string{
		"pebble_compactions":       fmt.Sprint(m.Compact.Count),
		"pebble_compaction_debt":   fmt.Sprint(m.Compact.EstimatedDebt),
		"pebble_disk_space":        fmt.Sprint(m.DiskSpaceUsage()),
		"pebble_block_cache_bytes": fmt.Sprint(m.BlockCache.Size),
	}
}
