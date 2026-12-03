package execution

import (
	"bytes"
	"encoding/json"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/cluster"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/requests"
)

// openNode arranca un nodo de un solo miembro con transporte en memoria y un
// worker con el ejecutor HTTP real.
func openNode(t *testing.T) *cluster.Node {
	t.Helper()
	return openNodeWith(t, nil)
}

// openNodeWith es openNode con un logger propio, para comprobar los logs.
func openNodeWith(t *testing.T, logger *slog.Logger) *cluster.Node {
	t.Helper()
	addr, tr := raft.NewInmemTransport("")
	n, err := cluster.Open(cluster.Options{Sealer: testSealer(t),
		ID:        "n1",
		DataDir:   t.TempDir(),
		Transport: tr,
		Logger:    logger,
		Tune: func(cfg *raft.Config) {
			cfg.HeartbeatTimeout = 50 * time.Millisecond
			cfg.ElectionTimeout = 50 * time.Millisecond
			cfg.LeaderLeaseTimeout = 25 * time.Millisecond
			cfg.CommitTimeout = 5 * time.Millisecond
		},
		Timing: cluster.Timing{
			Maintenance: 50 * time.Millisecond,
			BackoffBase: 5 * time.Millisecond,
			BackoffMax:  20 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Bootstrap([]raft.Server{{ID: "n1", Address: addr}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	for deadline := time.Now().Add(5 * time.Second); !n.IsLeader(); {
		if time.Now().After(deadline) {
			t.Fatal("el nodo único no llegó a líder")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return n
}

// encolar guarda la petición y propone CreateJob con su referencia.
func encolar(t *testing.T, n *cluster.Node, raw string, maxAttempts int) string {
	t.Helper()
	p, err := requests.Parse([]byte(raw), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Blobs().PutVerified(p.SHA256, p.Blob); err != nil {
		t.Fatal(err)
	}
	id := requests.NewID(time.Now().UTC())
	_, err = n.Propose(fsm.CreateJob{
		JobID:       id,
		At:          time.Now().UTC(),
		MaxAttempts: maxAttempts,
		Request:     fsm.PayloadRef{SHA256: p.SHA256, Size: p.Size},
	}, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// esperar devuelve el trabajo cuando alcanza un estado final.
func esperar(t *testing.T, n *cluster.Node, id string) fsm.Job {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if j, ok := n.Machine().Get(id); ok && j.Status.Terminal() {
			return j
		}
		time.Sleep(10 * time.Millisecond)
	}
	j, _ := n.Machine().Get(id)
	t.Fatalf("el trabajo %s no terminó: %+v", id, j)
	return fsm.Job{}
}

func TestEndToEndHTTPJobs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusCreated)
			w.Write([]byte("hecho"))
		case "/nope":
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte("no existe"))
		}
	}))
	defer srv.Close()

	n := openNode(t)
	ex := NewExecutor(n.Blobs(), ExecutorOptions{
		AttemptTimeout: 2 * time.Second,
		Transport:      TransportOptions{Policy: loopbackOK},
	})
	n.StartWorker(ex, cluster.WorkerOptions{
		Slots:   4,
		Poll:    10 * time.Millisecond,
		Timeout: 3 * time.Second,
		Admit:   NewHostGate(n.Blobs(), 2),
	})

	mk := func(url string) string {
		raw, _ := json.Marshal(requests.Input{Method: "GET", URL: url})
		return string(raw)
	}

	// Éxito: CompleteJob con el cuerpo como resultado.
	okID := encolar(t, n, mk(srv.URL+"/ok"), 3)
	j := esperar(t, n, okID)
	if j.Status != fsm.StatusCompleted || j.ResultStatusCode != 201 {
		t.Fatalf("éxito: %+v", j)
	}
	if body, err := n.Blobs().Get(j.Result.SHA256); err != nil || string(body) != "hecho" {
		t.Fatalf("resultado del éxito: %q, %v", body, err)
	}

	// 404: definitivo, un intento, respuesta conservada como resultado.
	nopeID := encolar(t, n, mk(srv.URL+"/nope"), 3)
	j = esperar(t, n, nopeID)
	if j.Status != fsm.StatusFailed || j.Attempts != 1 || j.Result == nil || j.ResultStatusCode != 404 {
		t.Fatalf("404: %+v", j)
	}
	if body, _ := n.Blobs().Get(j.Result.SHA256); string(body) != "no existe" {
		t.Fatalf("cuerpo del 404: %q", body)
	}

	// Destino privado: fallo definitivo sin intentos repetidos ni resultado.
	privID := encolar(t, n, mk("http://10.0.0.1:9/"), 3)
	j = esperar(t, n, privID)
	if j.Status != fsm.StatusFailed || j.Attempts != 1 || j.Result != nil || j.LastError != ErrForbiddenDestination.Error() {
		t.Fatalf("destino privado: %+v", j)
	}

	// Puerto cerrado en GET: recuperable, agota los 3 intentos y queda fallido.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	downID := encolar(t, n, mk(closedURL+"/"), 3)
	j = esperar(t, n, downID)
	if j.Status != fsm.StatusFailed || j.Attempts != 3 || len(j.History) != 3 {
		t.Fatalf("destino caído: intentos %d, historial %d, %+v", j.Attempts, len(j.History), j)
	}
}

// TestMetricsAndLogsFollowTheJob: los contadores de completados y fallidos suben,
// y cada trabajo deja líneas de log con su ID, intento y generación.
func TestMetricsAndLogsFollowTheJob(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ok" {
			w.Write([]byte("hecho"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	var logs bytes.Buffer
	n := openNodeWith(t, slog.New(slog.NewJSONHandler(&logs, nil)))
	ex := NewExecutor(n.Blobs(), ExecutorOptions{
		AttemptTimeout: 2 * time.Second,
		Transport:      TransportOptions{Policy: loopbackOK},
	})
	n.StartWorker(ex, cluster.WorkerOptions{Slots: 2, Poll: 10 * time.Millisecond, Timeout: 3 * time.Second})

	mk := func(url string) string {
		raw, _ := json.Marshal(requests.Input{Method: "GET", URL: url})
		return string(raw)
	}
	okID := encolar(t, n, mk(srv.URL+"/ok"), 3)
	esperar(t, n, okID)
	nopeID := encolar(t, n, mk(srv.URL+"/nope"), 3)
	esperar(t, n, nopeID)

	m := n.Metrics()
	if got := testutilCounter(t, m.RequestsCompleted); got != 1 {
		t.Fatalf("completados: %v; se esperaba 1", got)
	}
	if got := testutilCounter(t, m.RequestsFailed); got != 1 {
		t.Fatalf("fallidos: %v; se esperaba 1", got)
	}
	out := logs.String()
	okLine := `"job_id":"` + okID + `"`
	if !strings.Contains(out, "trabajo completado") || !strings.Contains(out, okLine) {
		t.Fatalf("falta la línea de log del trabajo completado:\n%s", out)
	}
	if !strings.Contains(out, `"node":"n1"`) || !strings.Contains(out, `"generation":`) || !strings.Contains(out, `"attempt":`) {
		t.Fatalf("las líneas de log no llevan nodo, intento y generación:\n%s", out)
	}
	if !strings.Contains(out, "trabajo fallido") || !strings.Contains(out, `"job_id":"`+nopeID+`"`) {
		t.Fatalf("falta la línea de log del trabajo fallido:\n%s", out)
	}
}

// testutilCounter lee el valor de un contador.
func testutilCounter(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	return testutil.ToFloat64(c)
}
