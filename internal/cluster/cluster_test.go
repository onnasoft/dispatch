package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/storage"
)

// harness es un cluster de nodos en el mismo proceso, unidos por transporte en
// memoria. Permite parar nodos, reiniciarlos y cortar enlaces.
type harness struct {
	t      *testing.T
	ids    []raft.ServerID
	addr   map[raft.ServerID]raft.ServerAddress
	dirs   map[raft.ServerID]string
	trans  map[raft.ServerID]*raft.InmemTransport
	nodes  map[raft.ServerID]*Node // nil si está parado
	tune   func(*raft.Config)
	timing Timing          // tiempos de mantenimiento; cero = producción
	sealer *storage.Sealer // keyring compartido por el cluster
}

// fastTune acorta los tiempos de raft para que las pruebas sean rápidas.
func fastTune(extra func(*raft.Config)) func(*raft.Config) {
	return func(cfg *raft.Config) {
		cfg.HeartbeatTimeout = 100 * time.Millisecond
		cfg.ElectionTimeout = 100 * time.Millisecond
		cfg.LeaderLeaseTimeout = 50 * time.Millisecond
		cfg.CommitTimeout = 5 * time.Millisecond
		cfg.LogOutput = io.Discard
		cfg.SnapshotInterval = 50 * time.Millisecond
		if extra != nil {
			extra(cfg)
		}
	}
}

func newHarness(t *testing.T, n int, extra func(*raft.Config)) *harness {
	t.Helper()
	h := &harness{
		sealer: testSealer(t),
		t:      t,
		addr:   map[raft.ServerID]raft.ServerAddress{},
		dirs:   map[raft.ServerID]string{},
		trans:  map[raft.ServerID]*raft.InmemTransport{},
		nodes:  map[raft.ServerID]*Node{},
		tune:   fastTune(extra),
	}
	root := t.TempDir()
	for i := 1; i <= n; i++ {
		id := raft.ServerID(fmt.Sprintf("n%d", i))
		h.ids = append(h.ids, id)
		h.addr[id] = raft.ServerAddress("addr-" + string(id))
		h.dirs[id] = filepath.Join(root, string(id))
	}
	t.Cleanup(func() {
		for _, id := range h.ids {
			if h.nodes[id] != nil {
				h.nodes[id].Close()
			}
		}
	})
	return h
}

// start arranca un nodo con un transporte nuevo y lo conecta con los que estén
// en marcha.
func (h *harness) start(id raft.ServerID) {
	h.t.Helper()
	_, tr := raft.NewInmemTransport(h.addr[id])
	h.trans[id] = tr
	for _, other := range h.ids {
		if other == id || h.nodes[other] == nil {
			continue
		}
		tr.Connect(h.addr[other], h.trans[other])
		h.trans[other].Connect(h.addr[id], tr)
	}
	n, err := Open(Options{Sealer: h.sealer, ID: id, DataDir: h.dirs[id], Transport: tr, Tune: h.tune, Timing: h.timing})
	if err != nil {
		h.t.Fatalf("Open(%s): %v", id, err)
	}
	h.nodes[id] = n
}

// stop desconecta el nodo del resto y lo cierra. Sus datos quedan en disco.
func (h *harness) stop(id raft.ServerID) {
	h.t.Helper()
	for _, other := range h.ids {
		if other != id && h.nodes[other] != nil {
			h.trans[other].Disconnect(h.addr[id])
		}
	}
	h.trans[id].DisconnectAll()
	if err := h.nodes[id].Close(); err != nil {
		h.t.Fatalf("Close(%s): %v", id, err)
	}
	h.nodes[id] = nil
}

// cut corta el enlace en ambos sentidos entre dos nodos.
func (h *harness) cut(a, b raft.ServerID) {
	h.trans[a].Disconnect(h.addr[b])
	h.trans[b].Disconnect(h.addr[a])
}

// heal restablece el enlace entre dos nodos en marcha.
func (h *harness) heal(a, b raft.ServerID) {
	h.trans[a].Connect(h.addr[b], h.trans[b])
	h.trans[b].Connect(h.addr[a], h.trans[a])
}

// bootstrap arranca todos los nodos y forma el cluster con los tres votantes.
func (h *harness) bootstrap() {
	h.t.Helper()
	for _, id := range h.ids {
		h.start(id)
	}
	var servers []raft.Server
	for _, id := range h.ids {
		servers = append(servers, raft.Server{ID: id, Address: h.addr[id], Suffrage: raft.Voter})
	}
	if err := h.nodes[h.ids[0]].Bootstrap(servers); err != nil {
		h.t.Fatalf("Bootstrap: %v", err)
	}
}

// leader espera a que haya un líder entre los nodos en marcha y lo devuelve.
func (h *harness) leader() (raft.ServerID, *Node) {
	h.t.Helper()
	var lid raft.ServerID
	var ln *Node
	h.eventually(10*time.Second, "líder", func() bool {
		for _, id := range h.ids {
			if n := h.nodes[id]; n != nil && n.IsLeader() {
				lid, ln = id, n
				return true
			}
		}
		return false
	})
	return lid, ln
}

// proposeUntil reintenta hasta confirmar la escritura o agotar el plazo.
// Reintenta solo errores de disponibilidad, no los de la FSM.
func (h *harness) proposeUntil(cmd fsm.Command, plazo time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(plazo)
	for {
		_, ln := h.leader()
		_, err := ln.Propose(cmd, 2*time.Second)
		if err == nil {
			return
		}
		if !errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrNotLeader) {
			h.t.Fatalf("Propose(%T): error inesperado: %v", cmd, err)
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("Propose(%T) no se confirmó en %v: %v", cmd, plazo, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func createCmd(id string) fsm.CreateJob {
	return fsm.CreateJob{JobID: id, At: at, MaxAttempts: 3, Request: fsm.PayloadRef{SHA256: "h", Size: 1}}
}

// running devuelve los nodos en marcha.
func (h *harness) running() []*Node {
	var out []*Node
	for _, id := range h.ids {
		if h.nodes[id] != nil {
			out = append(out, h.nodes[id])
		}
	}
	return out
}

// eventually comprueba una condición hasta el plazo.
func (h *harness) eventually(plazo time.Duration, what string, ok func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(plazo)
	for !ok() {
		if time.Now().After(deadline) {
			h.t.Fatalf("no se cumplió en %v: %s", plazo, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitConverged exige que todos los nodos en marcha tengan exactamente want
// trabajos y la misma codificación de estado.
func (h *harness) waitConverged(want int) {
	h.t.Helper()
	h.waitConvergedOn(want, h.runningIDs())
}

// waitConvergedOn exige la convergencia solo en los nodos indicados.
func (h *harness) waitConvergedOn(want int, ids []raft.ServerID) {
	h.t.Helper()
	h.convergeWithin(want, ids, 15*time.Second)
}

// convergeWithin exige la convergencia de los nodos indicados en un plazo dado.
func (h *harness) convergeWithin(want int, ids []raft.ServerID, plazo time.Duration) {
	h.t.Helper()
	h.eventually(plazo, fmt.Sprintf("convergencia de %v a %d trabajos", ids, want), func() bool {
		if len(ids) == 0 {
			return false
		}
		ref, err := h.nodes[ids[0]].Machine().Encode()
		if err != nil {
			h.t.Fatal(err)
		}
		for _, id := range ids {
			n := h.nodes[id]
			if n == nil || n.Machine().Len() != want {
				return false
			}
			b, err := n.Machine().Encode()
			if err != nil || !bytes.Equal(b, ref) {
				return false
			}
		}
		return true
	})
}

// runningIDs devuelve los ids de los nodos en marcha.
func (h *harness) runningIDs() []raft.ServerID {
	var out []raft.ServerID
	for _, id := range h.ids {
		if h.nodes[id] != nil {
			out = append(out, id)
		}
	}
	return out
}

func (h *harness) writeN(prefix string, n int) {
	for i := 0; i < n; i++ {
		h.proposeUntil(createCmd(fmt.Sprintf("%s-%d", prefix, i)), 10*time.Second)
	}
}

// otherThan devuelve un nodo en marcha distinto de x.
func (h *harness) otherThan(x raft.ServerID) raft.ServerID {
	for _, id := range h.ids {
		if id != x && h.nodes[id] != nil {
			return id
		}
	}
	h.t.Fatal("no hay otro nodo en marcha")
	return ""
}

// ---- escenarios ----

func TestReplicatesAndConverges(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	h.writeN("a", 30)
	h.waitConverged(30)
}

func TestOneFollowerDownKeepsAccepting(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	h.writeN("a", 5)
	h.waitConverged(5)

	lid, _ := h.leader()
	down := h.otherThan(lid)
	h.stop(down)

	h.writeN("b", 10)
	h.waitConverged(15)

	h.start(down)
	h.waitConverged(15)
}

func TestTwoDownRejectsWithoutConfirming(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	h.writeN("a", 5)
	h.waitConverged(5)

	lid, ln := h.leader()
	var stopped []raft.ServerID
	for _, id := range h.ids {
		if id != lid {
			h.stop(id)
			stopped = append(stopped, id)
		}
	}
	before := ln.Machine().Len()
	_, err := ln.Propose(createCmd("rechazada"), 500*time.Millisecond)
	if !errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrNotLeader) {
		t.Fatalf("sin quórum, Propose = %v; se esperaba ErrUnavailable o ErrNotLeader", err)
	}
	if got := ln.Machine().Len(); got != before {
		t.Fatalf("la escritura rechazada cambió el estado: %d -> %d", before, got)
	}

	for _, id := range stopped {
		h.start(id)
	}
	h.writeN("b", 1)
	// La entrada rechazada pudo replicarse antes del corte y confirmarse después:
	// su resultado es indeterminado. Son válidos 6 o 7 trabajos.
	// Todos los nodos deben coincidir en el mismo estado, con 6 o 7 trabajos.
	h.eventually(15*time.Second, "acuerdo entre nodos con 6 o 7 trabajos", func() bool {
		ids := h.runningIDs()
		ref, err := h.nodes[ids[0]].Machine().Encode()
		if err != nil {
			h.t.Fatal(err)
		}
		for _, id := range ids {
			n := h.nodes[id].Machine()
			if l := n.Len(); l != 6 && l != 7 {
				return false
			}
			b, err := n.Encode()
			if err != nil || !bytes.Equal(b, ref) {
				return false
			}
		}
		return true
	})
}

func TestRestartedNodesRecoverFromDisk(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	h.writeN("a", 12)
	h.waitConverged(12)

	for _, id := range h.ids {
		h.stop(id)
	}
	for _, id := range h.ids {
		h.start(id)
	}
	h.waitConverged(12)
	h.writeN("b", 3)
	h.waitConverged(15)
}

func TestIsolatedLeaderIsReplacedAndItsWriteIsDiscarded(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	h.writeN("a", 5)
	h.waitConverged(5)

	old, oldNode := h.leader()
	for _, id := range h.ids {
		if id != old {
			h.cut(old, id)
		}
	}
	// El líder aislado no puede confirmar: la escritura debe fallar.
	_, err := oldNode.Propose(createCmd("aislada"), 500*time.Millisecond)
	if err == nil {
		t.Fatal("el líder aislado confirmó una escritura sin quórum")
	}

	// Los otros dos eligen un nuevo líder y siguen aceptando escrituras.
	h.eventually(10*time.Second, "nuevo líder fuera del aislado", func() bool {
		for _, id := range h.ids {
			if id != old && h.nodes[id].IsLeader() {
				return true
			}
		}
		return false
	})
	for i := 0; i < 5; i++ {
		var ok bool
		for _, id := range h.ids {
			if id != old && h.nodes[id].IsLeader() {
				if _, err := h.nodes[id].Propose(createCmd(fmt.Sprintf("b-%d", i)), 2*time.Second); err == nil {
					ok = true
				}
			}
		}
		if !ok {
			t.Fatalf("el nuevo líder no confirmó la escritura b-%d", i)
		}
	}

	for _, id := range h.ids {
		if id != old {
			h.heal(old, id)
		}
	}
	h.waitConverged(10)
	for _, n := range h.running() {
		if _, found := n.Machine().Get("aislada"); found {
			t.Fatal("una escritura sin confirmar sobrevivió a la partición")
		}
	}
}

func TestPartitionedFollowerCatchesUp(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	h.writeN("a", 3)
	h.waitConverged(3)

	lid, _ := h.leader()
	f := h.otherThan(lid)
	for _, id := range h.ids {
		if id != f {
			h.cut(f, id)
		}
	}
	h.writeN("b", 20)
	var majority []raft.ServerID
	for _, id := range h.ids {
		if id != f {
			majority = append(majority, id)
		}
	}
	h.waitConvergedOn(23, majority)
	for _, id := range h.ids {
		if id != f {
			h.heal(f, id)
		}
	}
	h.waitConverged(23)
}

func TestLaggingNodeCatchesUpWithSnapshot(t *testing.T) {
	h := newHarness(t, 3, func(cfg *raft.Config) {
		cfg.SnapshotThreshold = 10
		cfg.TrailingLogs = 5
	})
	h.bootstrap()
	h.writeN("a", 3)
	h.waitConverged(3)

	lid, ln := h.leader()
	f := h.otherThan(lid)
	h.stop(f)

	h.writeN("b", 100)
	// El líder debe haber compactado su log: el nodo parado ya no puede
	// recibir las entradas que le faltan y necesitará un snapshot.
	h.eventually(15*time.Second, "compactación del log del líder", func() bool {
		first, err := ln.dir.Logs.FirstIndex()
		return err == nil && first > 30
	})

	h.start(f)
	h.waitConverged(103)
	if got := h.nodes[f].Machine().Restores(); got == 0 {
		t.Fatal("el nodo atrasado se sincronizó sin restaurar un snapshot")
	}
}

func TestNotLeaderErrorReportsLeader(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	lid, _ := h.leader()
	f := h.otherThan(lid)
	// El follower aprende quién es el líder con el siguiente heartbeat. Hasta
	// entonces, NotLeaderError lleva un líder vacío, que también es válido.
	h.eventually(2*time.Second, "el follower conoce al líder", func() bool {
		return h.nodes[f].Leader() == h.addr[lid]
	})
	_, err := h.nodes[f].Propose(createCmd("x"), time.Second)
	var nl *NotLeaderError
	if !errors.As(err, &nl) {
		t.Fatalf("follower Propose = %v; se esperaba NotLeaderError", err)
	}
	if nl.Leader != h.addr[lid] {
		t.Fatalf("líder reportado %q; se esperaba %q", nl.Leader, h.addr[lid])
	}
}
