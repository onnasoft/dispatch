package cluster

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/onnasoft/dispatch/internal/pki"
)

// testCA crea una CA de prueba.
func testCA(t *testing.T) *pki.Authority {
	t.Helper()
	ca, err := pki.NewAuthority("test-cluster")
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

// testNodeCert emite un certificado de nodo válido para 127.0.0.1.
func testNodeCert(t *testing.T, ca *pki.Authority, id string) *pki.NodeCert {
	t.Helper()
	c, err := ca.Issue(id, []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// tlsServer arranca un servidor HTTPS con certificado de la CA. Acepta clientes
// sin certificado; las rutas internas lo exigen en el handler.
func tlsServer(t *testing.T, ca *pki.Authority, cert *pki.NodeCert, h http.Handler) *httptest.Server {
	t.Helper()
	cfg, err := pki.ServerTLS(cert, ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(h)
	srv.TLS = cfg
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// mtlsClient es un cliente que presenta el certificado del nodo y verifica al
// servidor contra la CA.
func mtlsClient(t *testing.T, ca *pki.Authority, cert *pki.NodeCert) *http.Client {
	t.Helper()
	cfg, err := pki.PeerTLS(cert, ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg}}
}
