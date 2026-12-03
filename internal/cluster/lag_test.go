package cluster

import (
	"io"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/storage"
)

// TestFollowerLagExperiment mide si un follower se queda atrasado tras la última
// escritura confirmada. Solo corre con DISPATCH_LAG=<n> porque tarda.
//
// Cada iteración crea un trabajo y comprueba que los followers lo aplican en
// 500 ms. Se ejecuta con el barrier activo y con el barrier desactivado.
func TestFollowerLagExperiment(t *testing.T) {
	n := os.Getenv("DISPATCH_LAG")
	if n == "" {
		t.Skip("experimento: define DISPATCH_LAG=<iteraciones> para ejecutarlo")
	}
	iters, err := strconv.Atoi(n)
	if err != nil {
		t.Fatal(err)
	}
	for _, tr := range []string{"memoria", "tcp"} {
		for _, mode := range []struct {
			name    string
			barrier bool
		}{{"con barrier", true}, {"sin barrier", false}} {
			disableBarrier = !mode.barrier
			var lagged int
			var worst time.Duration
			if tr == "tcp" {
				lagged, worst = runLagTCP(t, iters)
			} else {
				lagged, worst = runLag(t, iters)
			}
			disableBarrier = false
			t.Logf("%s, %s: %d/%d iteraciones con un follower atrasado; peor retardo %v", tr, mode.name, lagged, iters, worst)
		}
	}
}

func runLag(t *testing.T, iters int) (lagged int, worst time.Duration) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	lid, ln := h.leader()
	var followers []string
	for _, id := range h.ids {
		if id != lid {
			followers = append(followers, string(id))
		}
	}
	for i := 0; i < iters; i++ {
		id := "lag-" + strconv.Itoa(i)
		start := time.Now()
		if _, err := ln.Propose(fsm.CreateJob{
			JobID: id, At: time.Now().UTC(), MaxAttempts: 3,
			Request: fsm.PayloadRef{SHA256: storage.Sum([]byte(id)), Size: 1},
		}, 3*time.Second); err != nil {
			t.Fatal(err)
		}
		caught := true
		for _, f := range h.ids {
			if f == lid {
				continue
			}
			ok := waitUntil(500*time.Millisecond, func() bool {
				_, found := h.nodes[f].Machine().Get(id)
				return found
			})
			if !ok {
				caught = false
			}
		}
		if !caught {
			lagged++
		} else if d := time.Since(start); d > worst {
			worst = d
		}
	}
	return lagged, worst
}

func waitUntil(plazo time.Duration, ok func() bool) bool {
	deadline := time.Now().Add(plazo)
	for time.Now().Before(deadline) {
		if ok() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return ok()
}

// runLagTCP es el mismo experimento con transporte TCP real entre tres nodos.
// Es el transporte que usa dispatchd, y donde se vio el atraso antes.
func runLagTCP(t *testing.T, iters int) (lagged int, worst time.Duration) {
	ids := []raft.ServerID{"n1", "n2", "n3"}
	trs := map[raft.ServerID]*raft.NetworkTransport{}
	var servers []raft.Server
	for _, id := range ids {
		tr, err := raft.NewTCPTransport("127.0.0.1:0", nil, 3, 2*time.Second, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { tr.Close() })
		trs[id] = tr
		servers = append(servers, raft.Server{ID: id, Address: tr.LocalAddr()})
	}
	nodes := map[raft.ServerID]*Node{}
	sealer := testSealer(t)
	for _, id := range ids {
		n, err := Open(Options{Sealer: sealer,
			ID:        id,
			DataDir:   t.TempDir(),
			Transport: trs[id],
			Tune: func(cfg *raft.Config) {
				cfg.HeartbeatTimeout = 100 * time.Millisecond
				cfg.ElectionTimeout = 100 * time.Millisecond
				cfg.LeaderLeaseTimeout = 50 * time.Millisecond
				cfg.CommitTimeout = 5 * time.Millisecond
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.Close()
		}
	})
	if err := nodes["n1"].Bootstrap(servers); err != nil {
		t.Fatal(err)
	}
	var ln *Node
	var lid raft.ServerID
	waitUntil(10*time.Second, func() bool {
		for _, id := range ids {
			if nodes[id].IsLeader() {
				lid, ln = id, nodes[id]
				return true
			}
		}
		return false
	})
	if ln == nil {
		t.Fatal("sin líder")
	}
	for i := 0; i < iters; i++ {
		id := "lag-" + strconv.Itoa(i)
		start := time.Now()
		if _, err := ln.Propose(fsm.CreateJob{
			JobID: id, At: time.Now().UTC(), MaxAttempts: 3,
			Request: fsm.PayloadRef{SHA256: storage.Sum([]byte(id)), Size: 1},
		}, 3*time.Second); err != nil {
			t.Fatal(err)
		}
		caught := true
		for _, f := range ids {
			if f == lid {
				continue
			}
			if !waitUntil(500*time.Millisecond, func() bool {
				_, found := nodes[f].Machine().Get(id)
				return found
			}) {
				caught = false
			}
		}
		if !caught {
			lagged++
		} else if d := time.Since(start); d > worst {
			worst = d
		}
	}
	return lagged, worst
}
