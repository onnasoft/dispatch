package execution

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/requests"
	"github.com/onnasoft/dispatch/internal/storage"
)

// loopbackOK permite solo 127.0.0.1, para llegar a los servidores de prueba.
// Todo lo demás sigue bloqueado.
var loopbackOK = Policy{Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}}

func newBlobs(t *testing.T) *storage.Blobs {
	t.Helper()
	b, err := storage.OpenBlobs(t.TempDir(), testSealer(t))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// jobFor guarda la petición como blob y devuelve el trabajo que la referencia.
func jobFor(t *testing.T, b *storage.Blobs, method, url string, retryUnsafe bool) fsm.Job {
	t.Helper()
	raw, _ := json.Marshal(requests.Input{
		Method:  method,
		URL:     url,
		Body:    map[bool]string{true: "cuerpo", false: ""}[method == "POST" || method == "PUT" || method == "PATCH"],
		Options: requests.Options{RetryUnsafe: retryUnsafe},
	})
	p, err := requests.Parse(raw, 1<<20)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if err := b.PutVerified(p.SHA256, p.Blob); err != nil {
		t.Fatal(err)
	}
	return fsm.Job{ID: "job", Request: fsm.PayloadRef{SHA256: p.SHA256, Size: p.Size}}
}

func newExec(t *testing.T, b *storage.Blobs, pol Policy, mut ...func(*ExecutorOptions)) *Executor {
	t.Helper()
	opt := ExecutorOptions{Transport: TransportOptions{Policy: pol}}
	for _, m := range mut {
		m(&opt)
	}
	return NewExecutor(b, opt)
}

func TestSuccessStoresBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte("creado"))
	}))
	defer srv.Close()
	b := newBlobs(t)
	res := newExec(t, b, loopbackOK).Execute(context.Background(), jobFor(t, b, "POST", srv.URL+"/x", true))
	if res.Err != "" || res.StatusCode != 201 || string(res.Body) != "creado" {
		t.Fatalf("resultado %+v", res)
	}
}

func TestSendsMethodHeadersAndBody(t *testing.T) {
	var gotMethod, gotHeader, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotHeader = r.Header.Get("X-Trace")
		buf := make([]byte, 16)
		n, _ := r.Body.Read(buf)
		gotBody = string(buf[:n])
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	b := newBlobs(t)
	raw, _ := json.Marshal(requests.Input{
		Method:  "PUT",
		URL:     srv.URL + "/v",
		Headers: map[string]string{"X-Trace": "abc"},
		Body:    "payload",
	})
	p, _ := requests.Parse(raw, 1<<20)
	b.PutVerified(p.SHA256, p.Blob)
	j := fsm.Job{ID: "j", Request: fsm.PayloadRef{SHA256: p.SHA256}}
	newExec(t, b, loopbackOK).Execute(context.Background(), j)
	if gotMethod != "PUT" || gotHeader != "abc" || gotBody != "payload" {
		t.Fatalf("el destino recibió %s %q %q", gotMethod, gotHeader, gotBody)
	}
}

// Clasificación D-08: cada caso fija si el fallo es recuperable y si la
// respuesta se conserva.
func TestStatusClassification(t *testing.T) {
	cases := []struct {
		name      string
		method    string
		unsafe    bool
		status    int
		retryable bool
		keepsBody bool
	}{
		{"404 es definitivo y se guarda", "GET", false, 404, false, true},
		{"501 es definitivo", "GET", false, 501, false, true},
		{"503 en GET es recuperable", "GET", false, 503, true, true},
		{"429 en PUT es recuperable", "PUT", false, 429, true, true},
		{"500 en GET es recuperable", "GET", false, 500, true, true},
		{"503 en POST sin retry_unsafe no se reintenta", "POST", false, 503, false, true},
		{"503 en POST con retry_unsafe sí se reintenta", "POST", true, 503, true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(c.status)
				w.Write([]byte("cuerpo remoto"))
			}))
			defer srv.Close()
			b := newBlobs(t)
			res := newExec(t, b, loopbackOK).Execute(context.Background(), jobFor(t, b, c.method, srv.URL+"/r", c.unsafe))
			if res.Err == "" || res.StatusCode != c.status {
				t.Fatalf("resultado %+v", res)
			}
			if res.Retryable != c.retryable {
				t.Fatalf("Retryable = %v; se esperaba %v", res.Retryable, c.retryable)
			}
			if (res.Body != nil) != c.keepsBody {
				t.Fatalf("cuerpo conservado = %v; se esperaba %v", res.Body != nil, c.keepsBody)
			}
		})
	}
}

func TestTransportErrorRetriesOnlyIdempotentMethods(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close() // puerto cerrado: error de conexión sin respuesta
	b := newBlobs(t)
	ex := newExec(t, b, loopbackOK)

	get := ex.Execute(context.Background(), jobFor(t, b, "GET", url+"/", false))
	if !get.Retryable || get.Err != "error de conexión" || get.StatusCode != 0 {
		t.Fatalf("GET tras error de conexión: %+v", get)
	}
	post := ex.Execute(context.Background(), jobFor(t, b, "POST", url+"/", false))
	if post.Retryable {
		t.Fatalf("POST tras error de conexión no debe reintentarse sin retry_unsafe: %+v", post)
	}
	if strings.Contains(get.Err, "127.0.0.1") || strings.Contains(get.Err, url) {
		t.Fatalf("el error expone la dirección del destino: %q", get.Err)
	}
}

func TestAttemptTimeoutIsRecoverableForIdempotentMethods(t *testing.T) {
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

	start := time.Now()
	res := ex.Execute(context.Background(), jobFor(t, b, "GET", srv.URL+"/lento", false))
	if res.Err != "tiempo agotado" || !res.Retryable {
		t.Fatalf("timeout en GET: %+v", res)
	}
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("el intento tardó %v; debía cortarse a 150 ms", el)
	}
}

func TestOversizedResponseIsBoundedAndFails(t *testing.T) {
	var written atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		chunk := make([]byte, 4096)
		for i := 0; i < 1000; i++ { // hasta ~4 MiB, sin parar si el cliente corta
			if _, err := w.Write(chunk); err != nil {
				return
			}
			written.Add(int64(len(chunk)))
		}
	}))
	defer srv.Close()
	b := newBlobs(t)
	ex := newExec(t, b, loopbackOK, func(o *ExecutorOptions) { o.MaxResponse = 1024 })
	res := ex.Execute(context.Background(), jobFor(t, b, "GET", srv.URL+"/grande", false))
	if res.Err != "respuesta demasiado grande" || res.Retryable || res.Body != nil {
		t.Fatalf("respuesta grande: %+v", res)
	}
}

func TestRedirectsAreFollowedAndRevalidated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/inicio":
			http.Redirect(w, r, "/final", http.StatusFound)
		case "/final":
			w.Write([]byte("llegó"))
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusFound)
		case "/salto-privado":
			http.Redirect(w, r, "http://10.0.0.1:9/", http.StatusFound)
		}
	}))
	defer srv.Close()
	b := newBlobs(t)
	ex := newExec(t, b, loopbackOK, func(o *ExecutorOptions) { o.MaxRedirects = 3 })

	ok := ex.Execute(context.Background(), jobFor(t, b, "GET", srv.URL+"/inicio", false))
	if ok.Err != "" || string(ok.Body) != "llegó" {
		t.Fatalf("redirección válida: %+v", ok)
	}
	loop := ex.Execute(context.Background(), jobFor(t, b, "GET", srv.URL+"/loop", false))
	if loop.Err != "demasiadas redirecciones" || loop.Retryable {
		t.Fatalf("bucle de redirección: %+v", loop)
	}
	priv := ex.Execute(context.Background(), jobFor(t, b, "GET", srv.URL+"/salto-privado", false))
	if priv.Err != ErrForbiddenDestination.Error() || priv.Retryable {
		t.Fatalf("redirección a red privada debe bloquearse sin reintento: %+v", priv)
	}
}

func TestPrivateDestinationIsBlockedWithoutConnecting(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	defer srv.Close()
	b := newBlobs(t)
	// Sin excepciones: el loopback del propio servidor de prueba está bloqueado.
	ex := newExec(t, b, Policy{})
	for _, url := range []string{srv.URL + "/", strings.Replace(srv.URL, "127.0.0.1", "localhost", 1) + "/"} {
		res := ex.Execute(context.Background(), jobFor(t, b, "GET", url, false))
		if res.Err != ErrForbiddenDestination.Error() || res.Retryable {
			t.Fatalf("%s: %+v", url, res)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("el servidor local recibió %d peticiones; debía recibir ninguna", n)
	}
}

func TestMissingRequestBlobIsInternalAndRetryable(t *testing.T) {
	b := newBlobs(t)
	res := newExec(t, b, loopbackOK).Execute(context.Background(), fsm.Job{ID: "j", Request: fsm.PayloadRef{SHA256: strings.Repeat("a", 64)}})
	if !res.Retryable || res.Err == "" {
		t.Fatalf("blob ausente: %+v", res)
	}
}

func TestHostGateLimitsPerHostWithoutBlockingOthers(t *testing.T) {
	b := newBlobs(t)
	g := NewHostGate(b, 2)
	a1 := jobFor(t, b, "GET", "https://a.example/uno", false)
	a2 := jobFor(t, b, "GET", "https://A.example/dos", false) // mismo host, distinta caja
	a3 := jobFor(t, b, "GET", "https://a.example/tres", false)
	other := jobFor(t, b, "GET", "https://b.example/", false)

	rel1, ok1 := g.Admit(a1)
	_, ok2 := g.Admit(a2)
	if !ok1 || !ok2 {
		t.Fatal("dos plazas para a.example deben concederse")
	}
	if _, ok := g.Admit(a3); ok {
		t.Fatal("la tercera plaza de a.example debe negarse")
	}
	if _, ok := g.Admit(other); !ok {
		t.Fatal("b.example no debe verse afectado por la saturación de a.example")
	}
	rel1()
	rel1() // liberar dos veces no debe contar de más
	if _, ok := g.Admit(a3); !ok {
		t.Fatal("tras liberar una plaza, a.example debe admitir de nuevo")
	}
	if _, ok := g.Admit(a3); ok {
		t.Fatal("la liberación doble no debe dar plazas de más")
	}
}
