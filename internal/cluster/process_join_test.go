package cluster

import (
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/onnasoft/dispatch/internal/pki"
)

// adminDoProc hace una petición de administrador a un proceso, con un certificado
// de administrador recién emitido por la CA del cluster.
func adminDoProc(t *testing.T, c *cluster3, ca *pki.Authority, addr, method, path, body string) (int, []byte) {
	t.Helper()
	keyPEM, csrPEM, err := pki.NewAdminRequest("ana")
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := ca.SignAdmin(csrPEM)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pki.LoadPool(c.ca)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		Certificates: []tls.Certificate{pair}, RootCAs: pool, MinVersion: tls.VersionTLS13,
	}}}
	req, err := http.NewRequest(method, "https://"+addr+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

// addNode arranca un nodo nuevo con certificado, keyring y puertos propios, y lo
// une al cluster con la API de administración. Sus semillas son las del cluster
// más él mismo; los nodos ya arrancados no cambian su -peers.
func addNode(t *testing.T, c *cluster3, id string) *proceso {
	t.Helper()
	ca, err := pki.LoadAuthority(c.root)
	if err != nil {
		t.Fatal(err)
	}
	nodeCert, err := ca.Issue(id, []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	paths := writeCert(t, c.root, id, nodeCert)
	c.certs[id] = [2]string{paths.cert, paths.key}
	keyBytes, err := os.ReadFile(c.key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.keyPath(id), keyBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	p := &proceso{
		id:       id,
		raftAddr: freeAddr(c.t),
		httpAddr: freeAddr(c.t),
		dir:      filepath.Join(c.root, "join", id),
	}
	p.peers = c.peers + fmt.Sprintf(",%s=%s@%s", id, p.raftAddr, p.httpAddr)
	c.procs[id] = p
	c.order = append(c.order, id)
	c.start(id)

	lid := c.waitLeader(20 * time.Second)
	body := fmt.Sprintf(`{"id":%q,"address":%q}`, id, p.raftAddr)
	if code, b := adminDoProc(t, c, ca, c.procs[lid].httpAddr, http.MethodPost, "/internal/members", body); code != http.StatusOK {
		t.Fatalf("AddVoter(%s): %d %s", id, code, b)
	}
	// El nodo nuevo se anuncia solo: todos los nodos vivos ven su dirección.
	c.eventually(30*time.Second, id+": la dirección aparece en el log de todos", func() bool {
		for _, nid := range c.running() {
			s, err := c.status(nid)
			if err != nil || s.HTTPAddrs[id] != p.httpAddr {
				return false
			}
		}
		return true
	})
	return p
}

// TestJoinedNodeNeedsNoPeersEditElsewhere: un nodo nuevo se une por la API de
// administración y se anuncia solo. Los tres nodos ya arrancados no cambian su
// -peers: aprenden su dirección HTTP desde el log. Con cuatro votantes, una escritura
// por el nodo nuevo se confirma y se replica.
func TestJoinedNodeNeedsNoPeersEditElsewhere(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de procesos: omitida con -short")
	}
	c := newCluster3(t)
	c.startAll()
	c.waitLeader(20 * time.Second)
	for i := 0; i < 3; i++ {
		if code, _ := c.post(c.order[i], i); code != http.StatusAccepted {
			t.Fatalf("POST previo a la unión: %d", code)
		}
	}
	c.waitConverged(3, 20*time.Second)

	addNode(t, c, "p4")

	ca, err := pki.LoadAuthority(c.root)
	if err != nil {
		t.Fatal(err)
	}
	lid := c.leaderID()
	code, b := adminDoProc(t, c, ca, c.procs[lid].httpAddr, http.MethodGet, "/internal/members", "")
	if code != http.StatusOK || strings.Count(string(b), `"suffrage"`) != 4 {
		t.Fatalf("miembros: %d %s; se esperaban 4 votantes", code, b)
	}
	if code, _ := c.post("p4", 99); code != http.StatusAccepted {
		t.Fatalf("POST por p4: %d; se esperaba 202", code)
	}
	c.waitConverged(4, 30*time.Second)
}

// TestMembershipChangeLosesNoConfirmedJob: se une un cuarto nodo, se quita uno de
// los originales y se apaga. Antes, durante y después del cambio se confirman
// trabajos. Al final, cada trabajo confirmado existe en todos los nodos vivos, y el
// cluster sigue aceptando escrituras con tres votantes.
func TestMembershipChangeLosesNoConfirmedJob(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de procesos: omitida con -short")
	}
	c := newCluster3(t)
	c.startAll()
	lid := c.waitLeader(20 * time.Second)

	var confirmed []string
	write := func(via string, n int) {
		t.Helper()
		code, id := c.post(via, n)
		if code != http.StatusAccepted {
			t.Fatalf("POST vía %s: %d; se esperaba 202", via, code)
		}
		confirmed = append(confirmed, id)
	}
	for i := 0; i < 5; i++ {
		write(c.order[i%3], i)
	}
	c.waitConverged(len(confirmed), 20*time.Second)

	// Cuarto nodo.
	addNode(t, c, "p4")
	for i := 5; i < 10; i++ {
		write("p4", i)
	}
	c.waitConverged(len(confirmed), 30*time.Second)

	// Quitar un original que no sea el líder, y apagarlo.
	var victim string
	for _, id := range []string{"p1", "p2", "p3"} {
		if id != lid {
			victim = id
			break
		}
	}
	ca, err := pki.LoadAuthority(c.root)
	if err != nil {
		t.Fatal(err)
	}
	code, b := adminDoProc(t, c, ca, c.procs[lid].httpAddr, http.MethodDelete, "/internal/members/"+victim, "")
	if code != http.StatusOK {
		t.Fatalf("quitar %s: %d %s", victim, code, b)
	}
	c.kill(victim)

	// Con tres votantes vivos, el cluster sigue aceptando.
	var survivors []string
	for _, id := range c.running() {
		survivors = append(survivors, id)
	}
	for i := 10; i < 15; i++ {
		write(survivors[i%len(survivors)], i)
	}
	c.waitConverged(len(confirmed), 30*time.Second)

	// Ningún trabajo confirmado se perdió, en ningún nodo vivo.
	for _, id := range c.running() {
		for _, jobID := range confirmed {
			if got := c.getJob(id, jobID); got != http.StatusOK {
				t.Fatalf("trabajo %s confirmado: %d en %s tras quitar %s", jobID, got, id, victim)
			}
		}
	}
}
