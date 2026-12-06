package cluster

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/pki"
)

// issueAdmin emite un certificado de administrador y devuelve su cliente mTLS y su
// serial canónico.
func issueAdmin(t *testing.T, ca *pki.Authority, name string) (*http.Client, string) {
	t.Helper()
	keyPEM, csrPEM, err := pki.NewAdminRequest(name)
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := ca.SignAdmin(csrPEM)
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
	cfg.MinVersion = tls.VersionTLS13
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg}}, pki.CertSerial(leaf)
}

// TestRevokedAdminLosesAccessEverywhere: un administrador revoca a otro. El revocado
// pierde el acceso en todos los nodos, el administrador que revoca sigue operando,
// y las reglas de quién puede revocar se cumplen.
func TestRevokedAdminLosesAccessEverywhere(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	ana, anaSerial := issueAdmin(t, ac.ca, "ana")
	bob, _ := issueAdmin(t, ac.ca, "bob")

	if code, _, _ := doAs(t, ana, ac.peers[lid], http.MethodGet, "/internal/members", ""); code != http.StatusOK {
		t.Fatalf("ana antes de la revocación: %d; se esperaba 200", code)
	}

	// Revocación de ana por bob, en el líder.
	body := `{"serial":"` + anaSerial + `"}`
	if code, b, _ := doAs(t, bob, ac.peers[lid], http.MethodPost, "/internal/admins/revocations", body); code != http.StatusOK {
		t.Fatalf("revocar: %d %s; se esperaba 200", code, b)
	}

	// Ana pierde el acceso en todos los nodos, cuando cada uno aplica la revocación.
	for _, id := range ac.ids {
		deadline := time.Now().Add(10 * time.Second)
		for {
			code, _, _ := doAs(t, ana, ac.peers[id], http.MethodGet, "/internal/members", "")
			if code == http.StatusForbidden {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("ana sigue accediendo en %s tras la revocación: %d", id, code)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	// Bob sigue operando.
	if code, _, _ := doAs(t, bob, ac.peers[lid], http.MethodGet, "/internal/members", ""); code != http.StatusOK {
		t.Fatalf("bob tras la revocación de ana: %d; se esperaba 200", code)
	}

	// Un serial mal formado: 400.
	if code, _, _ := doAs(t, bob, ac.peers[lid], http.MethodPost, "/internal/admins/revocations", `{"serial":"no-hex"}`); code != http.StatusBadRequest {
		t.Fatalf("serial inválido: %d; se esperaba 400", code)
	}

	// Un follower no propone: 409 con la dirección del líder.
	var follower raft.ServerID
	for _, id := range ac.ids {
		if id != lid {
			follower = id
			break
		}
	}
	if code, _, h := doAs(t, bob, ac.peers[follower], http.MethodPost, "/internal/admins/revocations", `{"serial":"AB"}`); code != http.StatusConflict || h.Get("X-Dispatch-Leader") == "" {
		t.Fatalf("revocar en follower: %d; se esperaba 409 con X-Dispatch-Leader", code)
	}

	// Un certificado de nodo no revoca: 403.
	if code, _, _ := doAs(t, ac.clients[lid], ac.peers[lid], http.MethodPost, "/internal/admins/revocations", `{"serial":"AB"}`); code != http.StatusForbidden {
		t.Fatalf("revocar con certificado de nodo: %d; se esperaba 403", code)
	}
}
