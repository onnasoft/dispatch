package cluster

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/pki"
)

// adminClient emite un certificado de administrador como lo haría el operador:
// la clave se genera aparte y solo la petición llega a la CA.
func adminClient(t *testing.T, ca *pki.Authority) *http.Client {
	t.Helper()
	keyPEM, csrPEM, err := pki.NewAdminRequest("ana")
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := ca.SignAdmin(csrPEM)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pki.PeerTLS(&pki.NodeCert{CertPEM: certPEM, KeyPEM: keyPEM}, ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg}}
}

// doAs hace una petición con el cliente indicado y devuelve código, cuerpo y cabeceras.
func doAs(t *testing.T, c *http.Client, addr, method, path, body string) (int, []byte, http.Header) {
	t.Helper()
	req, err := http.NewRequest(method, "https://"+addr+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b, resp.Header
}

// TestMembersRoutesNeedAdminCertificate: las rutas de membresía exigen un
// certificado de administrador. Sin certificado, 401. Con uno de nodo de la misma
// CA, 403. Con el de administrador, un follower responde 409 con la dirección del
// líder, y el líder quita un votante sin dejar de aceptar trabajos.
func TestMembersRoutesNeedAdminCertificate(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	addr := ac.peers[lid]
	admin := adminClient(t, ac.ca)

	// Sin certificado: 401.
	if code, _, _ := doAs(t, anonymousClient(ac.ca), addr, http.MethodGet, "/internal/members", ""); code != http.StatusUnauthorized {
		t.Fatalf("members sin certificado: %d; se esperaba 401", code)
	}
	// Con certificado de nodo de la misma CA: 403.
	if code, _, _ := doAs(t, ac.clients[lid], addr, http.MethodGet, "/internal/members", ""); code != http.StatusForbidden {
		t.Fatalf("members con certificado de nodo: %d; se esperaba 403", code)
	}

	// Listar con el administrador: tres votantes.
	code, body, _ := doAs(t, admin, addr, http.MethodGet, "/internal/members", "")
	if code != http.StatusOK {
		t.Fatalf("listar miembros: %d %s", code, body)
	}
	var ms []MemberView
	if err := json.Unmarshal(body, &ms); err != nil || len(ms) != 3 {
		t.Fatalf("miembros: %v (%v); se esperaban 3", ms, err)
	}

	// Un follower no quita miembros: 409 y la dirección del líder.
	var follower raft.ServerID
	for _, id := range ac.ids {
		if id != lid {
			follower = id
			break
		}
	}
	code, b2, h := doAs(t, admin, ac.peers[follower], http.MethodDelete, "/internal/members/"+string(follower), "")
	if code != http.StatusConflict || h.Get("X-Dispatch-Leader") == "" {
		t.Fatalf("DELETE en follower: %d %s; se esperaba 409 con X-Dispatch-Leader", code, b2)
	}

	// El líder quita a ese follower.
	if code, body, _ := doAs(t, admin, addr, http.MethodDelete, "/internal/members/"+string(follower), ""); code != http.StatusOK {
		t.Fatalf("quitar miembro: %d %s", code, body)
	}
	code, body, _ = doAs(t, admin, addr, http.MethodGet, "/internal/members", "")
	if err := json.Unmarshal(body, &ms); err != nil || code != http.StatusOK || len(ms) != 2 {
		t.Fatalf("tras quitar: código %d, miembros %v, %v", code, ms, err)
	}

	// Con dos votantes el cluster sigue confirmando trabajos.
	if code, _ := ac.create(lid, validBody("tras-quitar"), nil); code != http.StatusAccepted {
		t.Fatalf("POST tras quitar un miembro: %d; se esperaba 202", code)
	}
}
