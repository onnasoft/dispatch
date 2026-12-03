package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/hashicorp/raft"
)

func openTestLogs(t *testing.T, path string) *Logs {
	t.Helper()
	l, err := OpenLogs(path)
	if err != nil {
		t.Fatalf("OpenLogs: %v", err)
	}
	return l
}

func testLogs(from, to uint64) []*raft.Log {
	var out []*raft.Log
	for i := from; i <= to; i++ {
		out = append(out, &raft.Log{
			Index: i,
			Term:  1 + i/4,
			Type:  raft.LogCommand,
			Data:  []byte{byte(i), 'd', 'a', 't', 'a'},
		})
	}
	return out
}

func TestLogsRoundTripAndHidesChecksum(t *testing.T) {
	l := openTestLogs(t, filepath.Join(t.TempDir(), "raft.db"))
	defer l.Close()

	in := testLogs(1, 5)
	if err := l.StoreLogs(in); err != nil {
		t.Fatalf("StoreLogs: %v", err)
	}
	for _, want := range in {
		var got raft.Log
		if err := l.GetLog(want.Index, &got); err != nil {
			t.Fatalf("GetLog(%d): %v", want.Index, err)
		}
		if got.Index != want.Index || got.Term != want.Term || got.Type != want.Type || !bytes.Equal(got.Data, want.Data) {
			t.Fatalf("registro %d distinto: %+v", want.Index, got)
		}
		if got.Extensions != nil {
			t.Fatalf("registro %d: Extensions expuesto a raft: %v", want.Index, got.Extensions)
		}
	}
	if in[0].Extensions != nil {
		t.Fatal("StoreLogs modificó el registro original")
	}
}

func TestLogsAndStableStateSurviveReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.db")
	l := openTestLogs(t, path)
	if err := l.StoreLog(testLogs(1, 1)[0]); err != nil {
		t.Fatal(err)
	}
	if err := l.SetUint64([]byte("CurrentTerm"), 7); err != nil {
		t.Fatal(err)
	}
	if err := l.Set([]byte("LastVoteCand"), []byte("nodo-2")); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = openTestLogs(t, path)
	defer l.Close()
	term, err := l.GetUint64([]byte("CurrentTerm"))
	if err != nil || term != 7 {
		t.Fatalf("CurrentTerm = %d, %v; se esperaba 7", term, err)
	}
	cand, err := l.Get([]byte("LastVoteCand"))
	if err != nil || string(cand) != "nodo-2" {
		t.Fatalf("LastVoteCand = %q, %v", cand, err)
	}
	var got raft.Log
	if err := l.GetLog(1, &got); err != nil {
		t.Fatalf("GetLog tras reabrir: %v", err)
	}
}

func TestDetectsCorruptedLogRecord(t *testing.T) {
	l := openTestLogs(t, filepath.Join(t.TempDir(), "raft.db"))
	defer l.Close()
	if err := l.StoreLogs(testLogs(1, 3)); err != nil {
		t.Fatal(err)
	}

	// Simula corrupción en disco: cambia los datos del registro 2 y conserva su checksum.
	var rec raft.Log
	if err := l.BoltStore.GetLog(2, &rec); err != nil {
		t.Fatal(err)
	}
	rec.Data = []byte("alterado")
	if err := l.BoltStore.StoreLog(&rec); err != nil {
		t.Fatal(err)
	}

	var got raft.Log
	if err := l.GetLog(2, &got); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("GetLog(2) error = %v; se esperaba ErrCorruptLog", err)
	}
	if err := l.GetLog(1, &got); err != nil {
		t.Fatalf("el registro sano no debe fallar: %v", err)
	}
}

func TestRejectsRecordWithoutChecksum(t *testing.T) {
	l := openTestLogs(t, filepath.Join(t.TempDir(), "raft.db"))
	defer l.Close()
	// Escrito sin pasar por el envoltorio: no tiene checksum válido.
	if err := l.BoltStore.StoreLog(&raft.Log{Index: 1, Term: 1, Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	var got raft.Log
	if err := l.GetLog(1, &got); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("GetLog sin checksum = %v; se esperaba ErrCorruptLog", err)
	}
}

func TestDeleteRangeCompactsPrefix(t *testing.T) {
	l := openTestLogs(t, filepath.Join(t.TempDir(), "raft.db"))
	defer l.Close()
	if err := l.StoreLogs(testLogs(1, 10)); err != nil {
		t.Fatal(err)
	}
	if err := l.DeleteRange(1, 5); err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	first, err := l.FirstIndex()
	if err != nil || first != 6 {
		t.Fatalf("FirstIndex = %d, %v; se esperaba 6", first, err)
	}
	var got raft.Log
	if err := l.GetLog(5, &got); !errors.Is(err, raft.ErrLogNotFound) {
		t.Fatalf("GetLog(5) tras compactar = %v; se esperaba ErrLogNotFound", err)
	}
}

func TestSnapshotFileDetectsCorruption(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, testSealer(t))
	if err != nil {
		t.Fatal(err)
	}
	sink, err := d.Snapshots.Create(raft.SnapshotVersionMax, 10, 3, raft.Configuration{}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write([]byte("estado de la FSM")); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	states, err := filepath.Glob(filepath.Join(dir, "snapshots", "*", "state.bin"))
	if err != nil || len(states) != 1 {
		t.Fatalf("se esperaba un state.bin, hay %v (%v)", states, err)
	}
	if err := os.WriteFile(states[0], []byte("estado DAÑADO"), 0o600); err != nil {
		t.Fatal(err)
	}

	d, err = Open(dir, testSealer(t))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	metas, err := d.Snapshots.List()
	if err != nil || len(metas) != 1 {
		t.Fatalf("List = %d snapshots, %v", len(metas), err)
	}
	if _, _, err := d.Snapshots.Open(metas[0].ID); err == nil {
		t.Fatal("Open aceptó un snapshot corrupto")
	}
}
