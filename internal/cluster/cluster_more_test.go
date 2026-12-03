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

// TestOverTCPTransport comprueba que el cluster funciona con sockets reales,
// como cuando cada nodo es un proceso distinto.
func TestOverTCPTransport(t *testing.T) {
	root := t.TempDir()
	type member struct {
		id   raft.ServerID
		tr   *raft.NetworkTransport
		node *Node
		addr raft.ServerAddress
		dir  string
	}
	var members []*member
	for i := 1; i <= 3; i++ {
		tr, err := raft.NewTCPTransport("127.0.0.1:0", nil, 3, time.Second, io.Discard)
		if err != nil {
			t.Fatalf("NewTCPTransport: %v", err)
		}
		id := raft.ServerID(fmt.Sprintf("t%d", i))
		members = append(members, &member{
			id:   id,
			tr:   tr,
			addr: tr.LocalAddr(),
			dir:  filepath.Join(root, string(id)),
		})
	}
	t.Cleanup(func() {
		for _, m := range members {
			if m.node != nil {
				m.node.Close()
			}
			m.tr.Close()
		}
	})

	for _, m := range members {
		n, err := Open(Options{ID: m.id, DataDir: m.dir, Transport: m.tr, Tune: fastTune(nil)})
		if err != nil {
			t.Fatalf("Open(%s): %v", m.id, err)
		}
		m.node = n
	}
	var servers []raft.Server
	for _, m := range members {
		servers = append(servers, raft.Server{ID: m.id, Address: m.addr, Suffrage: raft.Voter})
	}
	if err := members[0].node.Bootstrap(servers); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}

	var leader *member
	deadline := time.Now().Add(10 * time.Second)
	for leader == nil {
		if time.Now().After(deadline) {
			t.Fatal("no hay líder sobre TCP")
		}
		for _, m := range members {
			if m.node.IsLeader() {
				leader = m
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	for i := 0; i < 20; i++ {
		_, err := leader.node.Propose(createCmd(fmt.Sprintf("tcp-%d", i)), 2*time.Second)
		if err != nil {
			t.Fatalf("Propose sobre TCP: %v", err)
		}
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		ok := true
		for _, m := range members {
			if m.node.Machine().Len() != 20 {
				ok = false
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("los nodos TCP no convergieron a 20 trabajos")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
