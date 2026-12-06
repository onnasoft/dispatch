package cluster

import (
	"net/http"
	"testing"
	"time"

	"github.com/onnasoft/dispatch/internal/pki"
)

// apiClient devuelve un cliente HTTPS con un certificado de cliente de la API emitido
// por la CA. Es el cliente que usan las pruebas para /api/v1; los certificados de nodo
// reciben 403 en esa ruta.
func apiClient(t *testing.T, ca *pki.Authority) *http.Client {
	t.Helper()
	keyPEM, csrPEM, err := pki.NewClientRequest("prueba")
	if err != nil {
		t.Fatal(err)
	}
	certPEM, err := ca.SignClient(csrPEM)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pki.PeerTLS(&pki.NodeCert{CertPEM: certPEM, KeyPEM: keyPEM}, ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg}}
}
