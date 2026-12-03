package execution

import (
	"context"
	"encoding/binary"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeDNS es un servidor DNS mínimo para pruebas. Responde a cada consulta A
// con la siguiente lista de IP de la secuencia; al agotarla repite la última.
// Las consultas AAAA reciben respuesta vacía. Cuenta las consultas A.
type fakeDNS struct {
	conn    net.PacketConn
	answers [][]net.IP
	queries atomic.Int64
	mu      sync.Mutex
}

func startFakeDNS(t *testing.T, answers ...[]net.IP) *fakeDNS {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	d := &fakeDNS{conn: conn, answers: answers}
	go d.serve()
	t.Cleanup(func() { conn.Close() })
	return d
}

// resolver devuelve un net.Resolver que envía sus consultas a este servidor.
func (d *fakeDNS) resolver() *net.Resolver {
	return &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var nd net.Dialer
			return nd.DialContext(ctx, "udp", d.conn.LocalAddr().String())
		},
	}
}

func (d *fakeDNS) serve() {
	buf := make([]byte, 512)
	for {
		n, addr, err := d.conn.ReadFrom(buf)
		if err != nil {
			return
		}
		resp, ok := d.respond(buf[:n])
		if ok {
			d.conn.WriteTo(resp, addr)
		}
	}
}

// respond construye la respuesta a una consulta. Solo entiende consultas con una
// pregunta, que es lo que envía el resolvedor de Go.
func (d *fakeDNS) respond(q []byte) ([]byte, bool) {
	if len(q) < 12 || binary.BigEndian.Uint16(q[4:6]) != 1 {
		return nil, false
	}
	// Recorre el nombre hasta el byte 0 final y lee QTYPE tras él.
	i := 12
	for i < len(q) && q[i] != 0 {
		i += int(q[i]) + 1
	}
	if i+5 > len(q) {
		return nil, false
	}
	qtype := binary.BigEndian.Uint16(q[i+1 : i+3])
	end := i + 5 // byte 0 + QTYPE(2) + QCLASS(2)

	var ips []net.IP
	if qtype == 1 { // A
		idx := int(d.queries.Add(1)) - 1
		d.mu.Lock()
		set := d.answers[min(idx, len(d.answers)-1)]
		d.mu.Unlock()
		for _, ip := range set {
			if v4 := ip.To4(); v4 != nil {
				ips = append(ips, v4)
			}
		}
	}

	resp := make([]byte, 0, 512)
	resp = append(resp, q[0], q[1]) // mismo ID
	resp = append(resp, 0x81, 0x80) // respuesta, RD y RA, RCODE 0
	resp = append(resp, 0, 1)       // QDCOUNT
	resp = binary.BigEndian.AppendUint16(resp, uint16(len(ips)))
	resp = append(resp, 0, 0, 0, 0) // NSCOUNT, ARCOUNT
	resp = append(resp, q[12:end]...)
	for _, ip := range ips {
		resp = append(resp, 0xC0, 0x0C)               // puntero al nombre de la pregunta
		resp = binary.BigEndian.AppendUint16(resp, 1) // TYPE A
		resp = binary.BigEndian.AppendUint16(resp, 1) // CLASS IN
		resp = binary.BigEndian.AppendUint32(resp, 0) // TTL 0: sin caché
		resp = binary.BigEndian.AppendUint16(resp, 4) // RDLENGTH
		resp = append(resp, ip...)                    // RDATA
	}
	return resp, true
}

// TestDNSRebindingIsBlockedAtConnectTime simula el ataque: el nombre resuelve
// primero a una IP pública y después a loopback. Cada intento vuelve a resolver,
// y la validación se hace sobre la IP a la que se conecta, así que el segundo
// intento debe bloquearse.
func TestDNSRebindingIsBlockedAtConnectTime(t *testing.T) {
	var hits atomic.Int64
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write([]byte("interno"))
	}))
	defer local.Close()
	_, port, _ := net.SplitHostPort(local.Listener.Addr().String())

	// TEST-NET-1 (192.0.2.0/24) es inalcanzable por especificación: el primer
	// intento falla al conectar, no por la política.
	dns := startFakeDNS(t,
		[]net.IP{net.ParseIP("192.0.2.1")},
		[]net.IP{net.ParseIP("127.0.0.1")},
	)
	b := newBlobs(t)
	ex := NewExecutor(b, ExecutorOptions{
		AttemptTimeout: 2 * time.Second,
		Transport: TransportOptions{
			Policy:      Policy{}, // sin excepciones: loopback bloqueado
			DialTimeout: 300 * time.Millisecond,
			Resolver:    dns.resolver(),
		},
	})
	url := "http://rebind.test:" + port + "/secreto"

	first := ex.Execute(context.Background(), jobFor(t, b, "GET", url, false))
	if first.Err == "" || first.Err == ErrForbiddenDestination.Error() {
		t.Fatalf("primer intento: debe fallar al conectar con la IP pública, no por política: %+v", first)
	}

	second := ex.Execute(context.Background(), jobFor(t, b, "GET", url, false))
	if second.Err != ErrForbiddenDestination.Error() || second.Retryable {
		t.Fatalf("segundo intento: el nombre ahora apunta a loopback y debe bloquearse: %+v", second)
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("el servidor interno recibió %d peticiones; debía recibir ninguna", n)
	}
	if n := dns.queries.Load(); n != 2 {
		t.Fatalf("consultas DNS A = %d; cada intento debe resolver de nuevo (se esperaban 2)", n)
	}
}

// TestEveryResolvedAddressIsChecked: si una misma respuesta DNS trae varias IP y
// la primera es pública, la segunda (loopback) también debe bloquearse.
func TestEveryResolvedAddressIsChecked(t *testing.T) {
	var hits atomic.Int64
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	defer local.Close()
	_, port, _ := net.SplitHostPort(local.Listener.Addr().String())

	dns := startFakeDNS(t, []net.IP{net.ParseIP("192.0.2.1"), net.ParseIP("127.0.0.1")})
	b := newBlobs(t)
	ex := NewExecutor(b, ExecutorOptions{
		AttemptTimeout: 2 * time.Second,
		Transport: TransportOptions{
			DialTimeout: 300 * time.Millisecond,
			Resolver:    dns.resolver(),
		},
	})
	res := ex.Execute(context.Background(), jobFor(t, b, "GET", "http://multi.test:"+port+"/", false))
	if hits.Load() != 0 {
		t.Fatalf("la segunda IP de la respuesta se conectó: %d peticiones", hits.Load())
	}
	if res.Err == "" {
		t.Fatalf("no debía haber éxito: %+v", res)
	}
}

// TestPostTimeoutIsNotRetriedWithoutRetryUnsafe: un POST que agota su tiempo
// puede haberse ejecutado ya; sin retry_unsafe no se reintenta.
func TestPostTimeoutIsNotRetriedWithoutRetryUnsafe(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-block:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(block)
	b := newBlobs(t)
	ex := newExec(t, b, loopbackOK, func(o *ExecutorOptions) { o.AttemptTimeout = 150 * time.Millisecond })

	res := ex.Execute(context.Background(), jobFor(t, b, "POST", srv.URL+"/cobro", false))
	if res.Err != "tiempo agotado" || res.Retryable {
		t.Fatalf("POST con timeout sin retry_unsafe: %+v", res)
	}
	resUnsafe := ex.Execute(context.Background(), jobFor(t, b, "POST", srv.URL+"/cobro", true))
	if !resUnsafe.Retryable {
		t.Fatalf("POST con timeout y retry_unsafe debe poder reintentarse: %+v", resUnsafe)
	}
}
