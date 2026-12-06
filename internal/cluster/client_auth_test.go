package cluster

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/pki"
)

// issueClient emite un certificado de cliente de la API y devuelve su cliente mTLS y
// su serial canónico, para poder revocarlo después.
func issueClient(t *testing.T, ca *pki.Authority, name string) (*http.Client, string) {
	t.Helper()
	keyPEM, csrPEM, err := pki.NewClientRequest(name)
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := ca.SignClient(csrPEM)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(certPEM)
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pki.PeerTLS(&pki.NodeCert{CertPEM: certPEM, KeyPEM: keyPEM}, ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg}}, pki.CertSerial(leaf)
}

// TestPublicAPIRequiresClientCertificate: la API pública responde 401 sin certificado,
// 403 con certificado de nodo (sin reenvío), y acepta un cliente o un administrador.
func TestPublicAPIRequiresClientCertificate(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	body := validBody("auth-1")

	anon := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: ac.ca.Pool(), MinVersion: tls.VersionTLS13}}}
	if code, _, _ := doAs(t, anon, ac.peers[lid], http.MethodPost, "/api/v1/requests", body); code != http.StatusUnauthorized {
		t.Fatalf("sin certificado: %d; se esperaba 401", code)
	}
	if code, _, _ := doAs(t, ac.clients[lid], ac.peers[lid], http.MethodPost, "/api/v1/requests", validBody("auth-2")); code != http.StatusForbidden {
		t.Fatalf("certificado de nodo sin reenvío: %d; se esperaba 403", code)
	}
	client, _ := issueClient(t, ac.ca, "ana")
	if code, _, _ := doAs(t, client, ac.peers[lid], http.MethodPost, "/api/v1/requests", validBody("auth-3")); code != http.StatusAccepted {
		t.Fatalf("certificado de cliente: %d; se esperaba 202", code)
	}
	admin, _ := issueAdmin(t, ac.ca, "bob")
	if code, _, _ := doAs(t, admin, ac.peers[lid], http.MethodPost, "/api/v1/requests", validBody("auth-4")); code != http.StatusAccepted {
		t.Fatalf("certificado de administrador: %d; se esperaba 202", code)
	}
}

// TestNodeCannotImpersonateAnotherNodeOnForward: un nodo solo reenvía con su propio
// ID en la cabecera de salto. Con otro ID, 403.
func TestNodeCannotImpersonateAnotherNodeOnForward(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	var follower raft.ServerID
	for _, id := range ac.ids {
		if id != lid {
			follower = id
			break
		}
	}
	// postAs reenvía desde follower al líder con el certificado de nodo de follower y la
	// cabecera de salto dada.
	postAs := func(hop raft.ServerID, body string) int {
		req, err := http.NewRequest(http.MethodPost, "https://"+ac.peers[lid]+"/api/v1/requests", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(hopHeader, string(hop))
		resp, err := ac.clients[follower].Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := postAs(lid, validBody("imp-1")); code != http.StatusForbidden {
		t.Fatalf("nodo %s fingiendo ser %s: %d; se esperaba 403", follower, lid, code)
	}
	if code := postAs(follower, validBody("imp-2")); code != http.StatusAccepted {
		t.Fatalf("reenvío legítimo con su propio ID: %d; se esperaba 202", code)
	}
}

// TestRevokedClientLosesAccessEverywhere: un administrador revoca a un cliente. El
// cliente recibe 403 en todos los nodos, y el resto de clientes siguen operando.
func TestRevokedClientLosesAccessEverywhere(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	ana, anaSerial := issueClient(t, ac.ca, "ana")
	luis, _ := issueClient(t, ac.ca, "luis")
	admin, _ := issueAdmin(t, ac.ca, "bob")

	if code, _, _ := doAs(t, ana, ac.peers[lid], http.MethodPost, "/api/v1/requests", validBody("rev-1")); code != http.StatusAccepted {
		t.Fatalf("ana antes de la revocación: %d", code)
	}
	body := `{"serial":"` + anaSerial + `"}`
	if code, b, _ := doAs(t, admin, ac.peers[lid], http.MethodPost, "/internal/certs/revocations", body); code != http.StatusOK {
		t.Fatalf("revocar: %d %s", code, b)
	}
	for _, id := range ac.ids {
		deadline := time.Now().Add(10 * time.Second)
		for {
			code, _, _ := doAs(t, ana, ac.peers[id], http.MethodPost, "/api/v1/requests", validBody("rev-2-"+string(id)))
			if code == http.StatusForbidden {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("ana sigue operando en %s tras la revocación: %d", id, code)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if code, _, _ := doAs(t, luis, ac.peers[lid], http.MethodPost, "/api/v1/requests", validBody("rev-3")); code != http.StatusAccepted {
		t.Fatalf("luis tras la revocación de ana: %d; se esperaba 202", code)
	}
	// Un cliente no puede revocar: 403 en la ruta de administración.
	if code, _, _ := doAs(t, luis, ac.peers[lid], http.MethodPost, "/internal/certs/revocations", body); code != http.StatusForbidden {
		t.Fatalf("cliente intentando revocar: %d; se esperaba 403", code)
	}
}
