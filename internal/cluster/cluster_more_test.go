package cluster

import (
	"fmt"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func TestLeaderCrashElectsNewLeader(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	h.writeN("a", 5)
	h.waitConverged(5)

	old, _ := h.leader()
	h.stop(old)

	// Los dos nodos restantes eligen líder y siguen aceptando escrituras.
	h.writeN("b", 5)
	h.waitConverged(10)

	// El antiguo líder vuelve desde disco y se pone al día.
	h.start(old)
	h.waitConverged(10)
	h.writeN("c", 1)
	h.waitConverged(11)
}

func TestJoinAddsVoters(t *testing.T) {
	h := newHarness(t, 3, nil)
	for _, id := range h.ids {
		h.start(id)
	}
	// Arranque con un solo votante. Los otros dos existen pero no votan.
	first := h.ids[0]
	if err := h.nodes[first].Bootstrap([]raft.Server{{ID: first, Address: h.addr[first], Suffrage: raft.Voter}}); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	h.writeN("a", 3)
	h.waitConvergedOn(3, []raft.ServerID{first})

	// Unión de los otros dos desde el líder.
	for _, id := range h.ids[1:] {
		if err := h.nodes[first].AddVoter(id, h.addr[id], 5*time.Second); err != nil {
			t.Fatalf("AddVoter(%s): %v", id, err)
		}
	}
	h.waitConverged(3)
	h.writeN("b", 2)
	h.waitConverged(5)
}

// tcpMember es un nodo con transporte TCP real sobre localhost.
type tcpMember struct {
	id   raft.ServerID
	tr   *raft.NetworkTransport
	node *Node
}

// newTCPCluster arranca tres nodos con sockets reales y forma el cluster.
func newTCPCluster(t *testing.T) []*tcpMember {
	t.Helper()
	root := t.TempDir()
	var members []*tcpMember
	var servers []raft.Server
	for i := 1; i <= 3; i++ {
		tr, err := raft.NewTCPTransport("127.0.0.1:0", nil, 3, time.Second, io.Discard)
		if err != nil {
			t.Fatalf("NewTCPTransport: %v", err)
		}
		id := raft.ServerID(fmt.Sprintf("t%d", i))
		members = append(members, &tcpMember{id: id, tr: tr})
		servers = append(servers, raft.Server{ID: id, Address: tr.LocalAddr(), Suffrage: raft.Voter})
	}
	t.Cleanup(func() {
		for _, m := range members {
			if m.node != nil {
				m.node.Close()
			}
			m.tr.Close()
		}
	})
	sealer := testSealer(t) // un keyring por cluster: los blobs se comparten
	for _, m := range members {
		n, err := Open(Options{Sealer: sealer, ID: m.id, DataDir: filepath.Join(root, string(m.id)), Transport: m.tr, Tune: fastTune(nil)})
		if err != nil {
			t.Fatalf("Open(%s): %v", m.id, err)
		}
		m.node = n
	}
	if err := members[0].node.Bootstrap(servers); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	return members
}

// tcpLeader espera un líder entre los miembros TCP.
func tcpLeader(t *testing.T, members []*tcpMember) *Node {
	t.Helper()
	var leader *Node
	deadline := time.Now().Add(10 * time.Second)
	for leader == nil {
		if time.Now().After(deadline) {
			t.Fatal("no hay líder sobre TCP")
		}
		for _, m := range members {
			if m.node.IsLeader() {
				leader = m.node
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return leader
}

// tcpConverged espera a que todos los miembros tengan n trabajos, o falla.
func tcpConverged(t *testing.T, members []*tcpMember, n int, plazo time.Duration) {
	t.Helper()
	deadline := time.Now().Add(plazo)
	for {
		ok := true
		for _, m := range members {
			if m.node.Machine().Len() != n {
				ok = false
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("los nodos TCP no convergieron a %d trabajos en %v", n, plazo)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestOverTCPTransport comprueba que el cluster funciona con sockets reales.
func TestOverTCPTransport(t *testing.T) {
	members := newTCPCluster(t)
	leader := tcpLeader(t, members)
	for i := 0; i < 20; i++ {
		if _, err := leader.Propose(createCmd(fmt.Sprintf("tcp-%d", i)), 2*time.Second); err != nil {
			t.Fatalf("Propose sobre TCP: %v", err)
		}
	}
	tcpConverged(t, members, 20, 10*time.Second)
}

// TestTCPLastWriteConvergesAtRest comprueba que, sobre sockets reales, una
// escritura seguida de silencio llega a todos los nodos en pocos segundos.
func TestTCPLastWriteConvergesAtRest(t *testing.T) {
	members := newTCPCluster(t)
	leader := tcpLeader(t, members)
	if _, err := leader.Propose(createCmd("solo-una"), 2*time.Second); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	tcpConverged(t, members, 1, 3*time.Second)
}

// TestLaggingNodeKeepsCatchingUp comprueba que un nodo que se sincroniza con
// snapshot sigue aplicando entradas nuevas después.
func TestLaggingNodeKeepsCatchingUp(t *testing.T) {
	h := newHarness(t, 3, func(cfg *raft.Config) {
		cfg.SnapshotThreshold = 10
		cfg.TrailingLogs = 5
	})
	h.bootstrap()
	h.writeN("a", 3)
	h.waitConverged(3)
	lid, _ := h.leader()
	f := h.otherThan(lid)
	h.stop(f)
	h.writeN("b", 60)
	h.start(f)
	h.waitConverged(63)
	h.writeN("c", 5)
	h.waitConverged(68)
}

// TestRecoveredClusterConvergesQuickly cubre el patrón de los procesos: dos
// nodos parados, reinicio, y una escritura tras recuperar el quórum. Comprueba
// que el estado converge en pocos segundos. En proceso in-memory no reproduce
// el atraso que se vio entre procesos reales.
func TestRecoveredClusterConvergesQuickly(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	h.writeN("a", 5)
	h.waitConverged(5)

	lid, _ := h.leader()
	var stopped []raft.ServerID
	for _, id := range h.ids {
		if id != lid {
			h.stop(id)
			stopped = append(stopped, id)
		}
	}
	for _, id := range stopped {
		h.start(id)
	}
	h.writeN("tras", 1)
	h.convergeWithin(6, h.runningIDs(), 3*time.Second)
}
