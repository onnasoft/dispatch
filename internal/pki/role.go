package pki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"fmt"
	"os"
	"time"
)

// ClientUsage es el uso extendido de un certificado de cliente de la API. El OID es
// de ejemplo, como AdminUsage: en un despliegue real se sustituye por uno propio.
var ClientUsage = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 59999, 1, 2}

// ClientValidity es la validez de un certificado de cliente: un año.
const ClientValidity = 365 * 24 * time.Hour

// newRoleRequest genera en el equipo del titular el par de claves y el CSR. La clave
// privada no sale de ese equipo.
func newRoleRequest(id, role string) (keyPEM, csrPEM []byte, err error) {
	if id == "" {
		return nil, nil, fmt.Errorf("pki: el %s necesita un identificador", role)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: id},
	}, key)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	return pemEncode("EC PRIVATE KEY", keyDER), pemEncode("CERTIFICATE REQUEST", csrDER), nil
}

// signRole firma un CSR con el uso extendido indicado. Comprueba la firma del CSR,
// para que quien lo envía demuestre que posee la clave privada.
func (a *Authority) signRole(csrPEM []byte, usage asn1.ObjectIdentifier, validity time.Duration, role string) ([]byte, error) {
	block, _ := pemDecode(csrPEM, "CERTIFICATE REQUEST")
	if block == nil {
		return nil, errors.New("pki: petición de certificado PEM inválida")
	}
	csr, err := x509.ParseCertificateRequest(block)
	if err != nil {
		return nil, err
	}
	if err := csr.CheckSignature(); err != nil {
		return nil, fmt.Errorf("pki: la petición no está firmada con su clave: %w", err)
	}
	if csr.Subject.CommonName == "" {
		return nil, fmt.Errorf("pki: la petición no tiene nombre de %s", role)
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: csr.Subject.CommonName},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(validity),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		UnknownExtKeyUsage:    []asn1.ObjectIdentifier{usage},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.Cert, csr.PublicKey, a.Key)
	if err != nil {
		return nil, err
	}
	return pemEncode("CERTIFICATE", der), nil
}

// hasUsage dice si el certificado lleva el uso extendido indicado.
func hasUsage(c *x509.Certificate, usage asn1.ObjectIdentifier) bool {
	if c == nil {
		return false
	}
	for _, oid := range c.UnknownExtKeyUsage {
		if oid.Equal(usage) {
			return true
		}
	}
	return false
}

// NewClientRequest genera el par de claves y el CSR de un cliente de la API.
func NewClientRequest(id string) (keyPEM, csrPEM []byte, err error) {
	return newRoleRequest(id, "cliente")
}

// SignClient firma la petición de un cliente de la API.
func (a *Authority) SignClient(csrPEM []byte) ([]byte, error) {
	return a.signRole(csrPEM, ClientUsage, ClientValidity, "cliente")
}

// IsClient dice si el certificado es de cliente de la API.
func IsClient(c *x509.Certificate) bool { return hasUsage(c, ClientUsage) }

// LoadCert lee un certificado y su clave sin exigir un rol. Quien llama decide qué
// rol necesita; el servidor lo comprueba en cada petición.
func LoadCert(certFile, keyFile string) (*NodeCert, error) {
	c, err := os.ReadFile(certFile)
	if err != nil {
		return nil, err
	}
	k, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, err
	}
	leaf, err := parseCert(c)
	if err != nil {
		return nil, err
	}
	if _, err := parseKey(k); err != nil {
		return nil, fmt.Errorf("pki: clave inválida: %w", err)
	}
	if !IsClient(leaf) && !IsAdmin(leaf) {
		return nil, errors.New("pki: el certificado no es de cliente ni de administrador")
	}
	return &NodeCert{CertPEM: c, KeyPEM: k}, nil
}

// ParseCertPEM lee el primer certificado de un PEM. Sirve para calcular el serial de
// un certificado que no se tiene cargado, por ejemplo el que va a revocarse.
func ParseCertPEM(pemData []byte) (*x509.Certificate, error) {
	return parseCert(pemData)
}
