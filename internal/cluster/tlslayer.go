package cluster

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/pki"
)

// TLSLayer es la capa de transporte de raft con mTLS. Cada conexión, en los dos
// sentidos, presenta un certificado de la CA del cluster: un nodo ajeno no puede
// unirse ni recibir tráfico de raft (decisión: cifrado en tránsito siempre).
type TLSLayer struct {
	ln     net.Listener
	client *tls.Config
}

// NewTLSLayer escucha en bind con el certificado del nodo. Solo acepta peers con
// certificado de la CA.
func NewTLSLayer(bind string, cert *pki.NodeCert, pool *x509.CertPool) (*TLSLayer, error) {
	server, err := pki.ServerTLS(cert, pool)
	if err != nil {
		return nil, err
	}
	// Raft exige certificado en el servidor también: no hay conexiones anónimas.
	server.ClientAuth = tls.RequireAndVerifyClientCert
	client, err := pki.PeerTLS(cert, pool)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, err
	}
	return &TLSLayer{ln: tls.NewListener(ln, server), client: client}, nil
}

// Accept acepta una conexión entrante ya verificada por el handshake.
func (l *TLSLayer) Accept() (net.Conn, error) { return l.ln.Accept() }

// Close cierra el listener.
func (l *TLSLayer) Close() error { return l.ln.Close() }

// Addr devuelve la dirección de escucha.
func (l *TLSLayer) Addr() net.Addr { return l.ln.Addr() }

// Dial abre una conexión mTLS hacia address. Verifica el certificado del peer
// contra la CA y el nombre de la dirección contra la SAN del certificado.
func (l *TLSLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	d := &net.Dialer{Timeout: timeout}
	return tls.DialWithDialer(d, "tcp", string(address), l.client)
}

// NewTLSTransport crea el transporte de raft sobre TLSLayer.
func NewTLSTransport(bind string, cert *pki.NodeCert, pool *x509.CertPool) (*raft.NetworkTransport, error) {
	layer, err := NewTLSLayer(bind, cert, pool)
	if err != nil {
		return nil, err
	}
	return raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream:  layer,
		MaxPool: 3,
		Timeout: 2 * time.Second,
		Logger:  nil,
	}), nil
}

var _ io.Closer = (*TLSLayer)(nil)
