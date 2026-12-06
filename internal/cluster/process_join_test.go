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

// adminDoProc hace una petición de administrador a un proceso.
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

// TestJoinedNodeNeedsNoPeersEditElsewhere: un nodo nuevo se une con AddVoter por la
// API de administración y se anuncia él mismo. Los tres nodos ya arrancados no
// cambian su -peers: aprenden la dirección HTTP del nodo nuevo desde el log.
func TestJoinedNodeNeedsNoPeersEditElsewhere(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de procesos: omitida con -short")
	}
	c := newCluster3(t)
	c.startAll()
	lid := c.waitLeader(20 * time.Second)
	for i := 0; i < 3; i++ {
		if code, _ := c.post(c.order[i], i); code != http.StatusAccepted {
			t.Fatalf("POST previo a la unión: %d", code)
		}
	}
	c.waitConverged(3, 20*time.Second)

	// Nodo nuevo: certificado, keyring y puertos propios. Sus semillas son las del
	// cluster más él mismo; los demás no cambian.
	ca, err := pki.LoadAuthority(c.root)
	if err != nil {
		t.Fatal(err)
	}
	const id = "p4"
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
		raftAddr: freeAddr(t),
		httpAddr: freeAddr(t),
		dir:      filepath.Join(c.root, "join", id),
	}
	p.peers = c.peers + fmt.Sprintf(",%s=%s@%s", id, p.raftAddr, p.httpAddr)
	c.procs[id] = p
	c.order = append(c.order, id)
	c.start(id)

	// El líder lo añade como votante. El nodo nuevo no sabe nada del cluster más
	// que sus semillas.
	leaderHTTP := c.procs[lid].httpAddr
	body := fmt.Sprintf(`{"id":%q,"address":%q}`, id, p.raftAddr)
	if code, b := adminDoProc(t, c, ca, leaderHTTP, http.MethodPost, "/internal/members", body); code != http.StatusOK {
		t.Fatalf("AddVoter: %d %s", code, b)
	}

	// El nodo nuevo se anuncia solo. Todos los nodos ya arrancados ven su dirección.
	c.eventually(30*time.Second, "la dirección de p4 aparece en el log de todos", func() bool {
		for _, nid := range []string{"p1", "p2", "p3", id} {
			s, err := c.status(nid)
			if err != nil || s.HTTPAddrs[id] != p.httpAddr {
				return false
			}
		}
		return true
	})

	// Cuatro votantes en la configuración de Raft.
	code, b := adminDoProc(t, c, ca, leaderHTTP, http.MethodGet, "/internal/members", "")
	if code != http.StatusOK || strings.Count(string(b), `"suffrage"`) != 4 {
		t.Fatalf("miembros: %d %s; se esperaban 4 votantes", code, b)
	}

	// Escrituras por el nodo nuevo, con reenvío al líder y replicación con cuatro votantes.
	if code, _ := c.post(id, 99); code != http.StatusAccepted {
		t.Fatalf("POST por p4: %d; se esperaba 202", code)
	}
	c.waitConverged(4, 30*time.Second)
}
