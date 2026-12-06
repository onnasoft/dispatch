package cluster

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/pki"
	"github.com/onnasoft/dispatch/internal/requests"
)

// apiCluster es un cluster de tres nodos con su API HTTP real en httptest.
type apiCluster struct {
	*harness
	api     *http.Client // certificado de cliente, para /api/v1
	apis    map[raft.ServerID]*API
	srvs    map[raft.ServerID]*httptest.Server
	peers   map[raft.ServerID]string
	clients map[raft.ServerID]*http.Client // mTLS: presentan el certificado del nodo
	ca      *pki.Authority
}

func newAPICluster(t *testing.T, timing Timing) *apiCluster {
	t.Helper()
	return newAPIClusterWith(t, timing, 0)
}

func newAPIClusterWith(t *testing.T, timing Timing, maxPending int) *apiCluster {
	t.Helper()
	h := newHarness(t, 3, nil)
	h.timing = timing
	h.bootstrap()
	ca := testCA(t)
	ac := &apiCluster{
		ca:      ca,
		harness: h,
		apis:    map[raft.ServerID]*API{},
		srvs:    map[raft.ServerID]*httptest.Server{},
		peers:   map[raft.ServerID]string{},
		clients: map[raft.ServerID]*http.Client{},
	}
	certs := map[raft.ServerID]*pki.NodeCert{}
	for _, id := range h.ids {
		certs[id] = testNodeCert(t, ca, string(id))
		ac.clients[id] = mtlsClient(t, ca, certs[id])
	}
	ac.api = apiClient(t, ca)
	// Los servidores se crean antes de la API: cada API necesita la dirección de
	// todos los peers.
	for _, id := range h.ids {
		cfg, err := pki.ServerTLS(certs[id], ca.Pool())
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewUnstartedServer(nil)
		srv.TLS = cfg
		ac.srvs[id] = srv
		ac.peers[id] = srv.Listener.Addr().String()
	}
	for _, id := range h.ids {
		ac.apis[id] = NewAPI(h.nodes[id], APIOptions{
			Self: id, Peers: ac.peers, Timeout: 3 * time.Second, MaxPending: maxPending, Client: ac.clients[id],
		})
		ac.srvs[id].Config.Handler = ac.apis[id].Handler()
		ac.srvs[id].StartTLS()
	}
	t.Cleanup(func() {
		for _, srv := range ac.srvs {
			srv.Close()
		}
	})
	return ac
}

// do envía una petición HTTP a un nodo y devuelve el código y el cuerpo.
func (ac *apiCluster) do(via raft.ServerID, method, path, body string, headers map[string]string) (int, []byte) {
	ac.t.Helper()
	req, err := http.NewRequest(method, "https://"+ac.peers[via]+path, strings.NewReader(body))
	if err != nil {
		ac.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := ac.api.Do(req)
	if err != nil {
		ac.t.Fatalf("%s %s vía %s: %v", method, path, via, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

// create envía una petición y devuelve el código y el id devuelto.
func (ac *apiCluster) create(via raft.ServerID, body string, headers map[string]string) (int, string) {
	ac.t.Helper()
	code, b := ac.do(via, http.MethodPost, "/api/v1/requests", body, headers)
	var r CreateResponse
	json.Unmarshal(b, &r)
	return code, r.ID
}

func validBody(path string) string {
	return fmt.Sprintf(`{"method":"POST","url":"https://example.com/%s","body":"hola"}`, path)
}

var uuidV7 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestCreateRequestReturns202AndReplicatesPayload(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	f := ac.otherThan(lid)

	body := validBody("uno")
	code, id := ac.create(f, body, nil) // un follower reenvía al líder
	if code != http.StatusAccepted {
		t.Fatalf("POST vía follower = %d; se esperaba 202", code)
	}
	if !uuidV7.MatchString(id) {
		t.Fatalf("id %q no es UUIDv7", id)
	}
	ac.waitConverged(1)

	// El estado es consultable desde cualquier nodo.
	code, b := ac.do(f, http.MethodGet, "/api/v1/requests/"+id, "", nil)
	if code != http.StatusOK || !strings.Contains(string(b), `"status":"pending"`) {
		t.Fatalf("GET estado = %d %s", code, b)
	}
	if code, _ := ac.do(f, http.MethodGet, "/api/v1/requests/"+id+"/result", "", nil); code != http.StatusNotFound {
		t.Fatalf("resultado de un trabajo pendiente = %d; se esperaba 404", code)
	}

	// El payload está en una mayoría de nodos antes del 202.
	p, err := requests.Parse([]byte(body), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	have := 0
	for _, id := range ac.ids {
		if ac.nodes[id].Blobs().Has(p.SHA256) {
			have++
		}
	}
	if have < 2 {
		t.Fatalf("el payload está en %d nodos; se esperaba una mayoría (2)", have)
	}
}

func TestCreateRequestValidationErrors(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()

	cases := map[string]struct {
		body string
		code int
	}{
		"método no permitido": {`{"method":"CONNECT","url":"https://e.com"}`, http.StatusBadRequest},
		"esquema inválido":    {`{"method":"GET","url":"ftp://e.com"}`, http.StatusBadRequest},
		"campo desconocido":   {`{"method":"GET","url":"https://e.com","x":1}`, http.StatusBadRequest},
		"JSON roto":           {`{"method":`, http.StatusBadRequest},
		"cabecera prohibida":  {`{"method":"GET","url":"https://e.com","headers":{"Host":"x"}}`, http.StatusBadRequest},
		"cuerpo demasiado":    {`{"method":"POST","url":"https://e.com","body":"` + strings.Repeat("x", 2<<20) + `"}`, http.StatusRequestEntityTooLarge},
	}
	for name, c := range cases {
		code, b := ac.do(lid, http.MethodPost, "/api/v1/requests", c.body, nil)
		if code != c.code {
			t.Fatalf("%s: código %d (%s); se esperaba %d", name, code, b, c.code)
		}
	}
	// Ningún rechazo debe crear trabajos.
	if n := ac.nodes[lid].Machine().Len(); n != 0 {
		t.Fatalf("las peticiones inválidas crearon %d trabajos", n)
	}
	// El error de validación nombra el campo afectado.
	_, b := ac.do(lid, http.MethodPost, "/api/v1/requests", `{"method":"GET","url":"ftp://e.com"}`, nil)
	if !strings.Contains(string(b), `"field":"url"`) {
		t.Fatalf("el error no indica el campo: %s", b)
	}
}

func TestIdempotencyKeyReplaysAndDetectsConflicts(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	key := map[string]string{"Idempotency-Key": "pedido-42"}

	code1, id1 := ac.create(lid, validBody("idem"), key)
	if code1 != http.StatusAccepted {
		t.Fatalf("primera creación = %d; se esperaba 202", code1)
	}
	code2, id2 := ac.create(lid, validBody("idem"), key)
	if code2 != http.StatusOK || id2 != id1 {
		t.Fatalf("replay = %d id %s; se esperaba 200 con el id %s", code2, id2, id1)
	}
	code3, _ := ac.create(lid, validBody("otra"), key)
	if code3 != http.StatusConflict {
		t.Fatalf("misma clave con otra petición = %d; se esperaba 409", code3)
	}
	ac.waitConverged(1)

	// Sin clave, cada petición crea un trabajo nuevo.
	_, a := ac.create(lid, validBody("sin-clave"), nil)
	_, b := ac.create(lid, validBody("sin-clave"), nil)
	if a == b {
		t.Fatal("sin Idempotency-Key, dos peticiones devolvieron el mismo trabajo")
	}
	if code, _ := ac.do(lid, http.MethodPost, "/api/v1/requests", validBody("x"), map[string]string{"Idempotency-Key": "con espacio"}); code != http.StatusBadRequest {
		t.Fatalf("clave inválida = %d; se esperaba 400", code)
	}
}

func TestCancelAndResultEndpoints(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	_, id := ac.create(lid, validBody("cancel"), nil)
	ac.waitConverged(1)

	if code, _ := ac.do(lid, http.MethodPost, "/api/v1/requests/"+id+"/cancel", "", nil); code != http.StatusAccepted {
		t.Fatalf("cancelar = %d; se esperaba 202", code)
	}
	code, b := ac.do(lid, http.MethodGet, "/api/v1/requests/"+id, "", nil)
	if code != http.StatusOK || !strings.Contains(string(b), `"status":"cancelled"`) {
		t.Fatalf("estado tras cancelar = %d %s", code, b)
	}
	if code, _ := ac.do(lid, http.MethodPost, "/api/v1/requests/"+id+"/cancel", "", nil); code != http.StatusConflict {
		t.Fatalf("cancelar dos veces = %d; se esperaba 409", code)
	}
	if code, _ := ac.do(lid, http.MethodPost, "/api/v1/requests/no-existe/cancel", "", nil); code != http.StatusNotFound {
		t.Fatalf("cancelar inexistente = %d; se esperaba 404", code)
	}
	if code, _ := ac.do(lid, http.MethodGet, "/api/v1/requests/no-existe", "", nil); code != http.StatusNotFound {
		t.Fatalf("consultar inexistente = %d; se esperaba 404", code)
	}
}

func TestNoQuorumReturns503AndOrphanBlobIsCollected(t *testing.T) {
	ac := newAPICluster(t, Timing{
		Maintenance: 50 * time.Millisecond,
		GCEvery:     50 * time.Millisecond,
		Grace:       300 * time.Millisecond,
	})
	lid, ln := ac.leader()
	var others []raft.ServerID
	for _, id := range ac.ids {
		if id != lid {
			others = append(others, id)
		}
	}
	for _, id := range others {
		ac.stop(id)
	}

	body := validBody("sin-quorum")
	code, _ := ac.create(lid, body, nil)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("sin quórum = %d; se esperaba 503", code)
	}
	if n := ln.Machine().Len(); n != 0 {
		t.Fatalf("una escritura sin quórum dejó %d trabajos", n)
	}

	// El blob local quedó huérfano. Tras el periodo de gracia, el GC lo elimina.
	p, _ := requests.Parse([]byte(body), 1<<20)
	if !ln.Blobs().Has(p.SHA256) {
		t.Fatal("se esperaba el blob huérfano antes del GC")
	}
	ac.eventually(5*time.Second, "GC del blob huérfano", func() bool {
		return !ln.Blobs().Has(p.SHA256)
	})
}

func TestQueueLimitReturns503WithRetryAfter(t *testing.T) {
	ac := newAPIClusterWith(t, Timing{}, 2)
	lid, _ := ac.leader()

	ac.create(lid, validBody("q1"), nil)
	_, keep := ac.create(lid, validBody("q2"), map[string]string{"Idempotency-Key": "clave-q2"})

	req, _ := http.NewRequest(http.MethodPost, "https://"+ac.peers[lid]+"/api/v1/requests", strings.NewReader(validBody("q3")))
	resp, err := ac.api.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("cola llena: código %d, Retry-After %q; se esperaba 503 con Retry-After", resp.StatusCode, resp.Header.Get("Retry-After"))
	}

	// Una replay de Idempotency-Key no crea nada, así que no necesita plaza.
	code, id := ac.create(lid, validBody("q2"), map[string]string{"Idempotency-Key": "clave-q2"})
	if code != http.StatusOK || id != keep {
		t.Fatalf("replay con cola llena = %d %s; se esperaba 200 con %s", code, id, keep)
	}

	// Cancelar un pendiente libera plaza.
	if code, _ := ac.do(lid, http.MethodPost, "/api/v1/requests/"+keep+"/cancel", "", nil); code != http.StatusAccepted {
		t.Fatalf("cancelar = %d", code)
	}
	if code, _ := ac.create(lid, validBody("q4"), nil); code != http.StatusAccepted {
		t.Fatalf("tras cancelar, la cola debe admitir otro trabajo: %d", code)
	}
}
