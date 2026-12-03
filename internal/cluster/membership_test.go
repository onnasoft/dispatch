package cluster

import (
	"testing"
	"time"
)

// TestRemoveVoterShrinksQuorum: tras quitar un votante, el cluster sigue
// confirmando con los dos restantes. Si cae otro, el líder no confirma nada.
func TestRemoveVoterShrinksQuorum(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.bootstrap() // arranca los tres nodos y forma el cluster
	h.writeN("a", 3)
	h.waitConverged(3)

	lid, ln := h.leader()
	victim := h.otherThan(lid)
	if err := ln.RemoveVoter(victim, 5*time.Second); err != nil {
		t.Fatalf("RemoveVoter(%s): %v", victim, err)
	}
	members, err := ln.Members()
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 2 {
		t.Fatalf("tras la baja hay %d miembros; se esperaban 2", len(members))
	}
	for _, m := range members {
		if m.ID == victim {
			t.Fatalf("%s sigue en la configuración tras la baja", victim)
		}
	}

	// El nodo dado de baja se apaga. Con los dos votantes restantes, sigue habiendo quórum.
	h.stop(victim)
	h.writeN("b", 2)
	h.waitConvergedOn(5, h.runningIDs())

	// Se apaga el segundo follower: queda un solo votante vivo, sin quórum.
	h.stop(h.otherThan(lid))
	if _, err := ln.Propose(createCmd("sin-quorum"), 500*time.Millisecond); err == nil {
		t.Fatal("un cluster sin quórum confirmó una escritura")
	}
}
