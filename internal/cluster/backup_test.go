package cluster

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/storage"
)

// openSingle abre un nodo de un miembro sobre dir, con el sealer dado.
func openSingle(t *testing.T, dir string, s *storage.Sealer) (*Node, raft.ServerAddress) {
	t.Helper()
	addr, tr := raft.NewInmemTransport("")
	n, err := Open(Options{
		Sealer: s, ID: "n1", DataDir: dir, Transport: tr,
		Tune: fastRaft, Timing: Timing{Maintenance: 50 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	return n, addr
}

// TestBackupAndRestoreKeepState: con el nodo parado, la copia restaura el mismo
// estado y los blobs se leen con el mismo keyring. Con el nodo en marcha, la
// copia se niega.
func TestBackupAndRestoreKeepState(t *testing.T) {
	s := testSealer(t)
	root := t.TempDir()
	src := filepath.Join(root, "src")

	n, addr := openSingle(t, src, s)
	if err := n.Bootstrap([]raft.Server{{ID: "n1", Address: addr}}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !n.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	var ids []string
	for i := 0; i < 3; i++ {
		sha, err := n.Blobs().Put([]byte{byte('a' + i)})
		if err != nil {
			t.Fatal(err)
		}
		id := "job-backup-" + string(rune('a'+i))
		if _, err := n.Propose(fsm.CreateJob{JobID: id, At: time.Now().UTC(), MaxAttempts: 1,
			Request: fsm.PayloadRef{SHA256: sha, Size: 1}}, 3*time.Second); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}

	// Con el nodo en marcha, la copia no se toma.
	if err := storage.Backup(src, filepath.Join(root, "bak-en-marcha")); !errors.Is(err, storage.ErrNodeRunning) {
		t.Fatalf("backup con nodo en marcha: %v; se esperaba ErrNodeRunning", err)
	}

	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	bak := filepath.Join(root, "bak")
	if err := storage.Backup(src, bak); err != nil {
		t.Fatalf("backup con nodo parado: %v", err)
	}

	// Restauración en un directorio nuevo, con el mismo keyring.
	dst := filepath.Join(root, "dst")
	if err := storage.Restore(bak, dst); err != nil {
		t.Fatal(err)
	}
	r, _ := openSingle(t, dst, s)
	t.Cleanup(func() { r.Close() })
	deadline = time.Now().Add(10 * time.Second)
	for !r.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !r.IsLeader() {
		t.Fatal("el nodo restaurado no llegó a líder")
	}
	// Ser líder no basta: las entradas del log se aplican a la FSM después de que
	// el líder confirme su primera entrada. Se espera a que el estado esté aplicado.
	deadline = time.Now().Add(10 * time.Second)
	for r.Machine().Len() != len(ids) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	for _, id := range ids {
		j, ok := r.Machine().Get(id)
		if !ok || j.Status != fsm.StatusPending {
			t.Fatalf("trabajo %s tras restaurar: %v %+v", id, ok, j)
		}
		if _, err := r.Blobs().Get(j.Request.SHA256); err != nil {
			t.Fatalf("blob de %s tras restaurar: %v", id, err)
		}
	}
}
