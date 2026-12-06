package cluster

import (
	"errors"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/storage"
)

// createJob es un comando de prueba. La FSM no comprueba el blob al crear el
// trabajo: solo hace falta que la entrada se confirme.
func createJob(id string) fsm.CreateJob {
	return fsm.CreateJob{
		JobID:       id,
		At:          time.Now().UTC(),
		MaxAttempts: 1,
		Request:     fsm.PayloadRef{SHA256: storage.Sum([]byte(id)), Size: int64(len(id))},
	}
}

// waitLeaderAmong espera a que uno de los ids indicados sea líder. Mira solo esos
// nodos: el líder aislado sigue creyéndose líder y no cuenta.
func (h *harness) waitLeaderAmong(ids []raft.ServerID, plazo time.Duration) *Node {
	h.t.Helper()
	var found *Node
	h.eventually(plazo, "un líder entre los nodos no aislados", func() bool {
		for _, id := range ids {
			if n := h.nodes[id]; n != nil && n.IsLeader() {
				found = n
				return true
			}
		}
		return false
	})
	return found
}

// TestLeaderPartitionKeepsConfirmedJobs: el líder queda aislado en ambos sentidos.
//   - Su escritura no se confirma: Propose devuelve error, nunca éxito.
//   - La mayoría elige líder nuevo y sigue confirmando trabajos.
//   - Al curar la partición, el líder viejo vuelve a follower, converge y no aparece
//     ningún trabajo que no se confirmó.
func TestLeaderPartitionKeepsConfirmedJobs(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	old, oldNode := h.leader()

	for i, id := range []string{"a", "b", "c", "d", "e"} {
		if _, err := oldNode.Propose(createJob(id), 3*time.Second); err != nil {
			t.Fatalf("escritura previa %d: %v", i, err)
		}
	}
	h.waitConverged(5)

	var survivors []raft.ServerID
	for _, id := range h.ids {
		if id != old {
			survivors = append(survivors, id)
		}
	}

	// Partición completa del líder: nadie llega a él y él no llega a nadie.
	for _, id := range survivors {
		h.cut(old, id)
	}

	// Escritura en el líder aislado: no puede confirmarse.
	_, err := oldNode.Propose(createJob("fantasma"), 2*time.Second)
	if err == nil {
		t.Fatal("el líder aislado confirmó una escritura sin quórum")
	}
	if !errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrNotLeader) {
		t.Logf("error del líder aislado: %v", err)
	}

	// La mayoría elige líder nuevo y confirma trabajos.
	newLeader := h.waitLeaderAmong(survivors, 15*time.Second)
	for _, id := range []string{"f", "g", "h", "i", "j"} {
		if _, err := newLeader.Propose(createJob(id), 3*time.Second); err != nil {
			t.Fatalf("escritura en la mayoría: %v", err)
		}
	}
	h.convergeWithin(10, survivors, 15*time.Second)

	// Curación: el líder viejo debe volver a follower, recibir lo que le falta y
	// descartar su entrada no confirmada.
	for _, id := range survivors {
		h.heal(old, id)
	}
	h.convergeWithin(10, h.ids, 30*time.Second)
	for _, id := range h.ids {
		if _, ok := h.nodes[id].Machine().Get("fantasma"); ok {
			t.Fatalf("%s contiene el trabajo no confirmado 'fantasma'", id)
		}
	}
}
