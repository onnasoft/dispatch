package cluster

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/pki"
	"github.com/onnasoft/dispatch/internal/storage"
)

// anonymousClient confía en la CA del cluster pero no presenta certificado.
func anonymousClient(ca *pki.Authority) *http.Client {
	return &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{
			RootCAs: ca.Pool(), MinVersion: tls.VersionTLS13,
		}},
	}
}

// TestInternalRoutesRequireNodeCertificate: las rutas internas rechazan a un
// cliente sin certificado (401) y aceptan al nodo con certificado de la CA.
func TestInternalRoutesRequireNodeCertificate(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	id := ac.ids[0]
	addr := ac.peers[id]
	anon := anonymousClient(ac.ca)

	for _, path := range []string{"/internal/status", "/internal/keyring", "/internal/blobs/" + storage.Sum([]byte("x"))} {
		resp, err := anon.Get("https://" + addr + path)
		if err != nil {
			t.Fatalf("GET %s sin certificado: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("GET %s sin certificado: %d; se esperaba 401", path, resp.StatusCode)
		}
	}

	resp, err := ac.clients[id].Get("https://" + addr + "/internal/keyring")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("keyring con certificado de nodo: %d", resp.StatusCode)
	}
}

// TestForeignCertificateCannotReachInternalRoutes: un certificado de otra CA no
// entra en las rutas internas. El cliente de Go no presenta un certificado cuyo
// emisor no está en la lista del servidor, así que la conexión llega anónima y
// se rechaza; en ningún caso responde 200.
func TestForeignCertificateCannotReachInternalRoutes(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	other, err := pki.NewAuthority("otro")
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := other.Issue("intruso", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pki.PeerTLS(foreign, ac.ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg}}
	id := ac.ids[0]
	resp, err := client.Get("https://" + ac.peers[id] + "/internal/keyring")
	if err == nil {
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Fatal("un certificado de otra CA obtuvo el keyring")
		}
	}
}

// TestKeyringFromPeerOpensItsBlobs: el keyring que entrega un peer abre los blobs
// que ese peer guardó; así un nodo que pierde su clave puede recuperarla.
func TestKeyringFromPeerOpensItsBlobs(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	src := ac.ids[0]
	sha, err := ac.nodes[src].Blobs().Put([]byte("payload-de-peticion"))
	if err != nil {
		t.Fatal(err)
	}

	// Los bytes cifrados tal como están en el disco del peer, y el sealer que llega
	// por red: solo así se prueba que el keyring recuperado es el correcto.
	sealed, err := os.ReadFile(filepath.Join(ac.dirs[src], "blobs", sha[:2], sha))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kr, err := FetchKeyring(ctx, ac.clients[ac.ids[1]], ac.peers, ac.ids[1])
	if err != nil {
		t.Fatalf("FetchKeyring: %v", err)
	}
	s, err := storage.NewSealer(kr)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := s.Open(sha, sealed)
	if err != nil || string(plain) != "payload-de-peticion" {
		t.Fatalf("keyring recuperado no abre el blob del peer: %q, %v", plain, err)
	}
	if _, err := s.Open(storage.Sum([]byte("otro")), sealed); err == nil {
		t.Fatal("un blob copiado bajo otro SHA no debe abrirse")
	}
}

// TestFetchKeyringWithoutPeersReportsUnavailable: sin ningún peer que responda,
// el nodo no obtiene clave y falla con ErrKeyUnavailable.
func TestFetchKeyringWithoutPeersReportsUnavailable(t *testing.T) {
	ca := testCA(t)
	client := mtlsClient(t, ca, testNodeCert(t, ca, "solo"))
	peers := map[raft.ServerID]string{"solo": "127.0.0.1:1", "muerto": "127.0.0.1:2"}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := FetchKeyring(ctx, client, peers, "solo"); err != ErrKeyUnavailable {
		t.Fatalf("sin peers: %v; se esperaba ErrKeyUnavailable", err)
	}
}
