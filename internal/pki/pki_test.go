package pki

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func mustCA(t *testing.T, name string) *Authority {
	t.Helper()
	a, err := NewAuthority(name)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestNodeCertVerifiesAgainstItsCAOnly(t *testing.T) {
	ca := mustCA(t, "cluster-A")
	other := mustCA(t, "cluster-B")
	cert, err := ca.Issue("n1", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := parseCert(cert.CertPEM)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leaf.Verify(verifyOpts(ca)); err != nil {
		t.Fatalf("certificado de su CA: %v", err)
	}
	if _, err := leaf.Verify(verifyOpts(other)); err == nil {
		t.Fatal("un certificado no debe verificar contra otra CA")
	}
}

func TestIssueRequiresIdentityAndAddress(t *testing.T) {
	ca := mustCA(t, "c")
	if _, err := ca.Issue("", []net.IP{net.ParseIP("127.0.0.1")}, nil); err == nil {
		t.Fatal("sin identificador debe fallar")
	}
	if _, err := ca.Issue("n1", nil, nil); err == nil {
		t.Fatal("sin IP ni DNS debe fallar")
	}
}

func TestPrivateKeyFilesArePrivate(t *testing.T) {
	ca := mustCA(t, "c")
	dir := t.TempDir()
	if err := ca.WriteCA(dir); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(dir, "ca.key"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("ca.key tiene permisos %v; debe ser 0600", info.Mode().Perm())
	}
	back, err := LoadAuthority(dir)
	if err != nil {
		t.Fatal(err)
	}
	if back.Cert.Subject.CommonName != "c" {
		t.Fatalf("CA recargada: %v", back.Cert.Subject)
	}
}

func TestServerAndPeerConfigsAreTLS13(t *testing.T) {
	ca := mustCA(t, "c")
	cert, _ := ca.Issue("n1", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	srv, err := ServerTLS(cert, ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	cli, err := PeerTLS(cert, ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	if srv.MinVersion != tls.VersionTLS13 || cli.MinVersion != tls.VersionTLS13 {
		t.Fatal("TLS 1.3 debe ser el mínimo")
	}
}

func verifyOpts(a *Authority) x509.VerifyOptions {
	return x509.VerifyOptions{Roots: a.Pool(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
}
