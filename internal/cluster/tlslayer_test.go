package cluster

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/pki"
)

// TestRaftOverMTLSReplicates: tres nodos con certificados de la misma CA eligen
// líder y replican a través de TLS con certificado de cliente.
func TestRaftOverMTLSReplicates(t *testing.T) {
	ca, err := pki.NewAuthority("test")
	if err != nil {
		t.Fatal(err)
	}
	ids := []raft.ServerID{"n1", "n2", "n3"}
	nodes := map[raft.ServerID]*Node{}
	var servers []raft.Server
	trs := map[raft.ServerID]*raft.NetworkTransport{}
	for _, id := range ids {
		cert, err := ca.Issue(string(id), []net.IP{net.ParseIP("127.0.0.1")}, nil)
		if err != nil {
			t.Fatal(err)
		}
		tr, err := NewTLSTransport("127.0.0.1:0", cert, ca.Pool())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { tr.Close() })
		trs[id] = tr
		servers = append(servers, raft.Server{ID: id, Address: tr.LocalAddr()})
	}
	sealer := testSealer(t)
	for _, id := range ids {
		n, err := Open(Options{Sealer: sealer,
			ID: id, DataDir: t.TempDir(), Transport: trs[id],
			Tune: fastRaft,
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.Close()
		}
	})
	if err := nodes["n1"].Bootstrap(servers); err != nil {
		t.Fatal(err)
	}
	var ln *Node
	waitUntil(10*time.Second, func() bool {
		for _, n := range nodes {
			if n.IsLeader() {
				ln = n
				return true
			}
		}
		return false
	})
	if ln == nil {
		t.Fatal("sin líder sobre TLS")
	}
	if _, err := ln.Propose(createCmd("sobre-tls"), 3*time.Second); err != nil {
		t.Fatal(err)
	}
	for id, n := range nodes {
		ok := waitUntil(5*time.Second, func() bool {
			_, found := n.Machine().Get("sobre-tls")
			return found
		})
		if !ok {
			t.Fatalf("%s no aplicó la entrada replicada sobre TLS", id)
		}
	}
}

// TestForeignCertificateCannotJoin: el servidor del cluster rechaza en el
// handshake a un peer con certificado de otra CA. Se comprueba el resultado del
// handshake en el servidor, no solo que la conexión falle en el cliente.
func TestForeignCertificateCannotJoin(t *testing.T) {
	ca, _ := pki.NewAuthority("cluster")
	intruso, _ := pki.NewAuthority("otro")
	certCluster, _ := ca.Issue("n1", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	certIntruso, _ := intruso.Issue("x", []net.IP{net.ParseIP("127.0.0.1")}, nil)

	server, err := NewTLSLayer("127.0.0.1:0", certCluster, ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	handshakes := make(chan error, 1)
	go func() {
		c, err := server.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		handshakes <- c.(*tls.Conn).Handshake()
	}()

	// El intruso confía en la CA del cluster, pero su certificado es de otra CA.
	pool := x509.NewCertPool()
	pool.AddCert(ca.Cert)
	client, err := NewTLSLayer("127.0.0.1:0", certIntruso, pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	if conn, err := client.Dial(raft.ServerAddress(server.Addr().String()), 2*time.Second); err == nil {
		conn.SetDeadline(time.Now().Add(2 * time.Second))
		conn.Write([]byte("hola"))
		conn.Close()
	}

	select {
	case err := <-handshakes:
		if err == nil {
			t.Fatal("el servidor aceptó un certificado de otra CA")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("el servidor no llegó a completar el handshake")
	}
}

func fastRaft(cfg *raft.Config) {
	cfg.HeartbeatTimeout = 100 * time.Millisecond
	cfg.ElectionTimeout = 100 * time.Millisecond
	cfg.LeaderLeaseTimeout = 50 * time.Millisecond
	cfg.CommitTimeout = 5 * time.Millisecond
}
