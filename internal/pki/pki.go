// Package pki genera la autoridad de certificación del cluster y los certificados
// de cada nodo. Todo el tráfico entre nodos usa mTLS con certificados de esta CA
// (decisión: cifrado en tránsito siempre, con autenticación de nodos).
package pki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// Validez por defecto. Los certificados de nodo caducan antes que la CA.
const (
	CAValidity   = 10 * 365 * 24 * time.Hour
	NodeValidity = 365 * 24 * time.Hour
)

// Authority es la CA del cluster con su clave privada.
type Authority struct {
	Cert    *x509.Certificate
	Key     *ecdsa.PrivateKey
	CertPEM []byte
}

// NewAuthority crea una CA nueva con nombre común name.
func NewAuthority(name string) (*Authority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(CAValidity),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &Authority{Cert: cert, Key: key, CertPEM: pemEncode("CERTIFICATE", der)}, nil
}

// NodeCert es el certificado de un nodo, con su clave privada.
type NodeCert struct {
	CertPEM []byte
	KeyPEM  []byte
}

// Issue firma un certificado para el nodo id. Válido como servidor y como
// cliente. Los IP y los nombres DNS van en la SAN: se verifican en cada conexión.
func (a *Authority) Issue(id string, ips []net.IP, dns []string) (*NodeCert, error) {
	if id == "" {
		return nil, errors.New("pki: el nodo necesita un identificador")
	}
	if len(ips) == 0 && len(dns) == 0 {
		return nil, errors.New("pki: el certificado necesita al menos una IP o un nombre DNS")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: id},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(NodeValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  ips,
		DNSNames:     dns,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.Cert, &key.PublicKey, a.Key)
	if err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	return &NodeCert{
		CertPEM: pemEncode("CERTIFICATE", der),
		KeyPEM:  pemEncode("EC PRIVATE KEY", keyDER),
	}, nil
}

// WriteCA escribe la CA en dir: ca.pem (público) y ca.key (privado, 0600).
func (a *Authority) WriteCA(dir string) error {
	keyDER, err := x509.MarshalECPrivateKey(a.Key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "ca.pem"), a.CertPEM, 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "ca.key"), pemEncode("EC PRIVATE KEY", keyDER), 0o600)
}

// LoadAuthority lee una CA escrita con WriteCA.
func LoadAuthority(dir string) (*Authority, error) {
	certPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		return nil, err
	}
	keyPEM, err := os.ReadFile(filepath.Join(dir, "ca.key"))
	if err != nil {
		return nil, err
	}
	cert, err := parseCert(certPEM)
	if err != nil {
		return nil, err
	}
	key, err := parseKey(keyPEM)
	if err != nil {
		return nil, err
	}
	return &Authority{Cert: cert, Key: key, CertPEM: certPEM}, nil
}

// Pool devuelve el conjunto de CA de confianza, para verificar a los peers.
func (a *Authority) Pool() *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(a.Cert)
	return p
}

// ServerTLS devuelve la configuración de un nodo. Acepta conexiones de clientes sin
// certificado (la API de clientes no tiene autenticación todavía), pero si un
// peer presenta certificado, debe ser de esta CA. Los endpoints internos exigen
// certificado verificado en el propio handler.
func ServerTLS(cert *NodeCert, pool *x509.CertPool) (*tls.Config, error) {
	pair, err := tls.X509KeyPair(cert.CertPEM, cert.KeyPEM)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{pair},
		ClientCAs:    pool,
		ClientAuth:   tls.VerifyClientCertIfGiven,
		MinVersion:   tls.VersionTLS13,
	}, nil
}

// PeerTLS devuelve la configuración de un nodo cuando actúa como cliente de
// otro. Siempre presenta su certificado y verifica el del servidor contra la CA.
func PeerTLS(cert *NodeCert, pool *x509.CertPool) (*tls.Config, error) {
	pair, err := tls.X509KeyPair(cert.CertPEM, cert.KeyPEM)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{pair},
		RootCAs:      pool,
		MinVersion:   tls.VersionTLS13,
	}, nil
}

// ReadNodeCert lee el certificado y la clave de un nodo desde ficheros.
func ReadNodeCert(certFile, keyFile string) (*NodeCert, error) {
	c, err := os.ReadFile(certFile)
	if err != nil {
		return nil, err
	}
	k, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, err
	}
	if _, err := tls.X509KeyPair(c, k); err != nil {
		return nil, fmt.Errorf("pki: par certificado/clave inválido: %w", err)
	}
	return &NodeCert{CertPEM: c, KeyPEM: k}, nil
}

func randomSerial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
}

func pemEncode(typ string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der})
}

func parseCert(certPEM []byte) (*x509.Certificate, error) {
	b, _ := pem.Decode(certPEM)
	if b == nil || b.Type != "CERTIFICATE" {
		return nil, errors.New("pki: certificado PEM inválido")
	}
	return x509.ParseCertificate(b.Bytes)
}

func parseKey(keyPEM []byte) (*ecdsa.PrivateKey, error) {
	b, _ := pem.Decode(keyPEM)
	if b == nil {
		return nil, errors.New("pki: clave PEM inválida")
	}
	return x509.ParseECPrivateKey(b.Bytes)
}

// LoadPool lee el certificado o certificados de CA de un fichero PEM y devuelve el
// conjunto de confianza para verificar a los peers.
func LoadPool(caFile string) (*x509.CertPool, error) {
	b, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, fmt.Errorf("pki: %s no contiene certificados PEM", caFile)
	}
	return pool, nil
}
