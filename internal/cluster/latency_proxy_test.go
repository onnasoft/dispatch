package cluster

import (
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// latencyProxy reenvía conexiones TCP a un destino real y retrasa cada trozo de datos
// que pasa por él, en ambos sentidos. Simula un enlace lento: cada mensaje que cruza
// el proxy llega con el retraso configurado. No corta nada.
type latencyProxy struct {
	ln     net.Listener
	target string
	delay  atomic.Int64 // nanosegundos
}

// newLatencyProxy escucha en un puerto libre de localhost y reenvía a target.
func newLatencyProxy(t *testing.T, target string) *latencyProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &latencyProxy{ln: ln, target: target}
	t.Cleanup(func() { ln.Close() })
	go p.accept()
	return p
}

// Addr es la dirección por la que los demás nodos llegan a este canal.
func (p *latencyProxy) Addr() string { return p.ln.Addr().String() }

// setDelay fija el retraso aplicado a los datos que cruzan el proxy.
func (p *latencyProxy) setDelay(d time.Duration) { p.delay.Store(int64(d)) }

func (p *latencyProxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		go p.serve(c)
	}
}

func (p *latencyProxy) serve(c net.Conn) {
	up, err := net.Dial("tcp", p.target)
	if err != nil {
		c.Close()
		return
	}
	go p.pipe(up, c)
	p.pipe(c, up)
}

// pipe copia src a dst con el retraso configurado. Al terminar, cierra ambos lados.
func (p *latencyProxy) pipe(dst, src net.Conn) {
	defer dst.Close()
	defer src.Close()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if d := time.Duration(p.delay.Load()); d > 0 {
				time.Sleep(d)
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			if err != io.EOF {
				return
			}
			return
		}
	}
}
