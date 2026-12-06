package cluster

import (
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// TestTwoNodesCrashSimultaneously: con tres votantes, dos nodos caen a la vez. El
// superviviente no tiene quórum: sus escrituras no se confirman. Al reiniciar los dos,
// vuelve el quórum, lo confirmado antes de la caída sigue ahí y el cluster converge.
func TestTwoNodesCrashSimultaneously(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap()
	_, leader := h.leader()

	confirmed := 0
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		if _, err := leader.Propose(createJob(id), 3*time.Second); err != nil {
			t.Fatalf("escritura previa: %v", err)
		}
		confirmed++
	}
	h.waitConverged(confirmed)

	// Caen dos nodos a la vez; el tercero queda solo.
	var survivor raft.ServerID
	var down []raft.ServerID
	for _, id := range h.ids {
		if h.nodes[id] == leader && len(down) < 2 {
			continue
		}
		if len(down) < 2 {
			down = append(down, id)
		} else {
			survivor = id
		}
	}
	for _, id := range down {
		h.stop(id)
	}
	if survivor == "" {
		survivor = h.ids[0]
	}

	// Sin quórum no hay confirmación: el superviviente no puede aceptar escrituras.
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := h.nodes[survivor].Propose(createJob("solo"), 1*time.Second)
		if err == nil {
			t.Fatal("un nodo solo confirmó una escritura sin quórum")
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Vuelven los dos: el quórum se recupera y las escrituras vuelven a confirmarse.
	for _, id := range down {
		h.start(id)
	}
	_, nl := h.leader()
	for _, id := range []string{"f", "g"} {
		if _, err := nl.Propose(createJob(id), 3*time.Second); err != nil {
			t.Fatalf("escritura tras la recuperación: %v", err)
		}
		confirmed++
	}

	// Lo que dio éxito está en todos los nodos. Un timeout no es un fallo: en Raft
	// la entrada puede confirmarse después, así que el estado puede contener además
	// algunas de las escrituras que dieron error. Todos los nodos deben coincidir.
	deadline = time.Now().Add(15 * time.Second)
	for {
		ok := true
		var ref []byte
		for _, id := range h.ids {
			n := h.nodes[id]
			b, err := n.Machine().Encode()
			if err != nil {
				t.Fatal(err)
			}
			if ref == nil {
				ref = b
			} else if string(b) != string(ref) {
				ok = false
			}
			if n.Machine().Len() < confirmed {
				ok = false
			}
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("los nodos no convergen tras la recuperación")
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, id := range h.ids {
		for _, jobID := range []string{"a", "b", "c", "d", "e", "f", "g"} {
			if _, ok := h.nodes[id].Machine().Get(jobID); !ok {
				t.Fatalf("%s perdió el trabajo confirmado %q", id, jobID)
			}
		}
	}
}
