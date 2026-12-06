package pki

import (
	"crypto/x509"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// AdminUsage es el uso extendido que distingue un certificado de administrador de
// uno de nodo. El OID es de ejemplo, de un arco privado: en un despliegue real se
// sustituye por un OID propio registrado. Cambiarlo invalida los certificados ya
// emitidos.
var AdminUsage = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 59999, 1, 1}

// AdminValidity es la validez del certificado de administrador. Es corta a
// propósito: renovarlo obliga a revisar el acceso.
const AdminValidity = 180 * 24 * time.Hour

// NewAdminRequest genera en el equipo del administrador el par de claves y la
// petición de certificado (CSR). La clave privada no sale de ese equipo: solo el
// CSR se envía a quien opera la CA.
func NewAdminRequest(id string) (keyPEM, csrPEM []byte, err error) {
	return newRoleRequest(id, "administrador")
}

// SignAdmin firma una petición de certificado de administrador. Comprueba la firma
// del CSR, para que quien lo envía demuestre que posee la clave privada.
func (a *Authority) SignAdmin(csrPEM []byte) ([]byte, error) {
	return a.signRole(csrPEM, AdminUsage, AdminValidity, "administrador")
}

// IsAdmin dice si el certificado lleva el uso extendido de administrador.
func IsAdmin(c *x509.Certificate) bool { return hasUsage(c, AdminUsage) }

// LoadAdminCert lee el certificado y la clave de un administrador. Falla si el
// certificado no es de administrador: así un certificado de nodo no se usa por
// error para operar el cluster.
func LoadAdminCert(certFile, keyFile string) (*NodeCert, error) {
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
	if !IsAdmin(leaf) {
		return nil, errors.New("pki: el certificado no es de administrador")
	}
	if _, err := parseKey(k); err != nil {
		return nil, fmt.Errorf("pki: clave de administrador inválida: %w", err)
	}
	return &NodeCert{CertPEM: c, KeyPEM: k}, nil
}

// pemDecode lee un bloque PEM del tipo esperado.
func pemDecode(b []byte, typ string) ([]byte, *pem.Block) {
	blk, _ := pem.Decode(b)
	if blk == nil || blk.Type != typ {
		return nil, nil
	}
	return blk.Bytes, blk
}

// NormalizeSerial deja un serial de certificado en la forma canónica que usa el
// cluster: hexadecimal en mayúsculas, sin ceros a la izquierda. Acepta la salida de
// `openssl x509 -serial` (con "serial=" delante o con dos puntos entre bytes).
func NormalizeSerial(s string) (string, error) {
	s = strings.TrimPrefix(strings.TrimSpace(s), "serial=")
	s = strings.ReplaceAll(s, ":", "")
	s = strings.ToUpper(strings.TrimSpace(s))
	if s == "" {
		return "", errors.New("pki: serial vacío")
	}
	for _, r := range s {
		if !strings.ContainsRune("0123456789ABCDEF", r) {
			return "", fmt.Errorf("pki: serial %q no es hexadecimal", s)
		}
	}
	s = strings.TrimLeft(s, "0")
	if s == "" {
		s = "0"
	}
	return s, nil
}

// CertSerial devuelve el serial canónico de un certificado.
func CertSerial(c *x509.Certificate) string {
	s, _ := NormalizeSerial(c.SerialNumber.Text(16))
	return s
}
