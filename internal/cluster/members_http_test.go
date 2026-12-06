package cluster

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/hashicorp/raft"
)

// TestMembersRoutesNeedNodeCertificateAndRemoveVoter: las rutas de membresía exigen
// certificado de nodo, un follower responde 409 con la dirección del líder, y el
// líder quita un votante sin dejar de aceptar trabajos.
func TestMembersRoutesNeedNodeCertificateAndRemoveVoter(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()

	// Sin certificado de nodo: 401.
	anon := anonymousClient(ac.ca)
	resp, err := anon.Get("https://" + ac.peers[lid] + "/internal/members")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("members sin certificado: %d; se esperaba 401", resp.StatusCode)
	}

	// Listar: tres votantes.
	code, body := ac.do(lid, http.MethodGet, "/internal/members", "", nil)
	if code != http.StatusOK {
		t.Fatalf("listar miembros: %d %s", code, body)
	}
	var ms []MemberView
	if err := json.Unmarshal(body, &ms); err != nil {
		t.Fatal(err)
	}
	if len(ms) != 3 {
		t.Fatalf("miembros: %d; se esperaban 3", len(ms))
	}

	// Un follower no quita miembros: responde 409 y dice quién es el líder.
	var follower raft.ServerID
	for _, id := range ac.ids {
		if id != lid {
			follower = id
			break
		}
	}
	r2, b2 := ac.rawDo(follower, http.MethodDelete, "/internal/members/"+string(follower), "", nil)
	if r2.StatusCode != http.StatusConflict || r2.Header.Get("X-Dispatch-Leader") == "" {
		t.Fatalf("DELETE en follower: %d %s; se esperaba 409 con X-Dispatch-Leader", r2.StatusCode, b2)
	}

	// El líder quita a ese follower.
	code, body = ac.do(lid, http.MethodDelete, "/internal/members/"+string(follower), "", nil)
	if code != http.StatusOK {
		t.Fatalf("quitar miembro: %d %s", code, body)
	}
	code, body = ac.do(lid, http.MethodGet, "/internal/members", "", nil)
	if err := json.Unmarshal(body, &ms); err != nil || code != http.StatusOK || len(ms) != 2 {
		t.Fatalf("tras quitar: código %d, miembros %v, %v", code, ms, err)
	}

	// Con dos votantes el cluster sigue confirmando trabajos.
	if code, _ := ac.create(lid, validBody("tras-quitar"), nil); code != http.StatusAccepted {
		t.Fatalf("POST tras quitar un miembro: %d; se esperaba 202", code)
	}
}
