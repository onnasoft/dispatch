package pki

import (
	"bytes"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAdminCertificateIsRecognizedAndNodeIsNot(t *testing.T) {
	ca, err := NewAuthority("test")
	if err != nil {
		t.Fatal(err)
	}
	_, csr, err := NewAdminRequest("ana")
	if err != nil {
		t.Fatal(err)
	}
	adminPEM, err := ca.SignAdmin(csr)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := parseCert(adminPEM)
	if err != nil {
		t.Fatal(err)
	}
	if !IsAdmin(admin) {
		t.Fatal("el certificado de administrador no se reconoce como tal")
	}
	node, err := ca.Issue("n1", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	nodeLeaf, err := parseCert(node.CertPEM)
	if err != nil {
		t.Fatal(err)
	}
	if IsAdmin(nodeLeaf) {
		t.Fatal("un certificado de nodo no debe contar como administrador")
	}
	// Ambos pertenecen a la misma CA: la diferencia es solo el uso extendido.
	if _, err := admin.Verify(x509.VerifyOptions{Roots: ca.Pool(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		t.Fatalf("el administrador no verifica como cliente: %v", err)
	}
}

func TestAdminRequestKeepsPrivateKeyOutOfTheCSR(t *testing.T) {
	key, csr, err := NewAdminRequest("ana")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(key), "PRIVATE KEY") {
		t.Fatal("la clave no está en formato PEM privado")
	}
	if strings.Contains(string(csr), "PRIVATE KEY") || bytes.Contains(csr, key) {
		t.Fatal("la petición contiene material privado")
	}
}

func TestSignAdminRejectsForgedRequest(t *testing.T) {
	ca, err := NewAuthority("test")
	if err != nil {
		t.Fatal(err)
	}
	_, csr, err := NewAdminRequest("ana")
	if err != nil {
		t.Fatal(err)
	}
	// Cambiar un byte del CSR invalida su firma.
	bad := bytes.Replace(csr, []byte("A"), []byte("B"), 1)
	if bytes.Equal(bad, csr) {
		bad = append([]byte{}, csr...)
		bad[len(bad)/2] ^= 0x01
	}
	if _, err := ca.SignAdmin(bad); err == nil {
		t.Fatal("una petición alterada no debe firmarse")
	}
	if _, err := ca.SignAdmin([]byte("no es pem")); err == nil {
		t.Fatal("una entrada que no es PEM no debe firmarse")
	}
}

func TestLoadAdminCertRejectsNodeCertificate(t *testing.T) {
	ca, err := NewAuthority("test")
	if err != nil {
		t.Fatal(err)
	}
	node, err := ca.Issue("n1", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	c := filepath.Join(dir, "n1.pem")
	k := filepath.Join(dir, "n1.key")
	os.WriteFile(c, node.CertPEM, 0o644)
	os.WriteFile(k, node.KeyPEM, 0o600)
	if _, err := LoadAdminCert(c, k); err == nil {
		t.Fatal("un certificado de nodo no debe cargarse como administrador")
	}
}
