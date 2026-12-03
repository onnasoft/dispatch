package cluster

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
)

// TestChaosAcknowledgedJobsSurviveRestarts: con reinicios aleatorios de un nodo
// cada vez, ningún trabajo confirmado (Propose sin error) se pierde, todos los
// nodos acaban con el mismo estado y los invariantes de la FSM se cumplen.
// DISPATCH_CHAOS_SEED fija la semilla para reproducir un fallo.
func TestChaosAcknowledgedJobsSurviveRestarts(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de caos: omitida con -short")
	}
	seed := time.Now().UnixNano()
	if s := os.Getenv("DISPATCH_CHAOS_SEED"); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		seed = v
	}
	t.Logf("semilla: %d", seed)
	rng := rand.New(rand.NewSource(seed))

	h := newHarness(t, 3, nil)
	h.timing = Timing{Maintenance: 50 * time.Millisecond}
	h.bootstrap()

	acked := map[string]bool{}
	seq := 0
	// write intenta confirmar k trabajos con el líder actual. Un fallo sin
	// confirmar no cuenta como confirmado: puede o no aparecer en el log.
	write := func(k int) {
		for i := 0; i < k; i++ {
			seq++
			id := fmt.Sprintf("chaos-%d", seq)
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				_, ln := h.leaderOrNil()
				if ln == nil {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				sha, err := ln.Blobs().Put([]byte(id))
				if err != nil {
					t.Fatal(err)
				}
				_, err = ln.Propose(fsm.CreateJob{JobID: id, At: time.Now().UTC(), MaxAttempts: 1,
					Request: fsm.PayloadRef{SHA256: sha, Size: int64(len(id))}}, time.Second)
				if err == nil {
					acked[id] = true
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
	}

	ids := append([]raft.ServerID(nil), h.ids...)
	write(4)
	for round := 0; round < 12; round++ {
		victim := ids[rng.Intn(len(ids))]
		h.stop(victim)
		write(3)
		h.start(victim)
		write(2)
	}

	// Convergencia: todos los nodos con el mismo estado, que incluye lo confirmado.
	deadline := time.Now().Add(30 * time.Second)
	for {
		if chaosConverged(h, acked) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no convergen los nodos con %d trabajos confirmados (semilla %d)", len(acked), seed)
		}
		time.Sleep(50 * time.Millisecond)
	}

	for _, id := range h.ids {
		n := h.nodes[id]
		if err := n.Machine().CheckInvariants(); err != nil {
			t.Fatalf("invariantes en %s: %v (semilla %d)", id, err, seed)
		}
		for job := range acked {
			if _, ok := n.Machine().Get(job); !ok {
				t.Fatalf("%s perdió el trabajo confirmado %s (semilla %d)", id, job, seed)
			}
		}
	}
}

// leaderOrNil devuelve el líder si hay uno en marcha; si no, nil.
func (h *harness) leaderOrNil() (raft.ServerID, *Node) {
	for _, id := range h.runningIDs() {
		if n := h.nodes[id]; n != nil && n.IsLeader() {
			return id, n
		}
	}
	return "", nil
}

// chaosConverged indica si todos los nodos en marcha tienen el mismo estado y
// contienen todos los trabajos confirmados.
func chaosConverged(h *harness, acked map[string]bool) bool {
	ids := h.runningIDs()
	if len(ids) != len(h.ids) {
		return false
	}
	ref, err := h.nodes[ids[0]].Machine().Encode()
	if err != nil {
		return false
	}
	for _, id := range ids {
		b, err := h.nodes[id].Machine().Encode()
		if err != nil || !bytes.Equal(b, ref) {
			return false
		}
		for job := range acked {
			if _, ok := h.nodes[id].Machine().Get(job); !ok {
				return false
			}
		}
	}
	return true
}
