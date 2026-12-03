package cluster

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/storage"
)

// TestCloseDrainsInFlightJob: el apagado ordenado espera a un trabajo en curso,
// que termina y se confirma antes de que el nodo se detenga.
func TestCloseDrainsInFlightJob(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.timing = Timing{
		Maintenance: 50 * time.Millisecond,
		BackoffBase: 10 * time.Millisecond,
		BackoffMax:  50 * time.Millisecond,
		Drain:       5 * time.Second,
	}
	h.bootstrap()
	_, ln := h.leader()

	slow := ExecutorFunc(func(ctx context.Context, job fsm.Job) Result {
		time.Sleep(300 * time.Millisecond)
		return Result{StatusCode: 200, Body: []byte("terminado")}
	})
	ln.StartWorker(slow, WorkerOptions{Slots: 1, Poll: 10 * time.Millisecond, LeaseDuration: 2 * time.Second, Timeout: 3 * time.Second})
	submit(t, ln, "en-curso", 3)
	waitStatus(t, h, "en-curso", 5*time.Second, fsm.StatusProcessing)

	start := time.Now()
	ln.Close()
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("el apagado tardó %v; debía esperar solo a los 300 ms del trabajo", el)
	}
	job, _ := ln.Machine().Get("en-curso")
	if job.Status != fsm.StatusCompleted || job.Result == nil {
		t.Fatalf("el trabajo en curso debía completarse antes de parar: %+v", job)
	}
}

// TestCloseAbandonsJobsAfterDrainTimeout: si el trabajo no termina dentro del
// plazo, se abandona sin reportar. Queda en processing hasta que venza su lease.
func TestCloseAbandonsJobsAfterDrainTimeout(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.timing = Timing{
		Maintenance: 50 * time.Millisecond,
		BackoffBase: 10 * time.Millisecond,
		BackoffMax:  50 * time.Millisecond,
		Drain:       200 * time.Millisecond,
	}
	h.bootstrap()
	_, ln := h.leader()

	// Respeta el contexto: al abandonar, se cancela y devuelve de inmediato.
	stuck := ExecutorFunc(func(ctx context.Context, job fsm.Job) Result {
		select {
		case <-ctx.Done():
			return Result{Err: "cancelado"}
		case <-time.After(time.Minute):
			return Result{StatusCode: 200}
		}
	})
	ln.StartWorker(stuck, WorkerOptions{Slots: 1, Poll: 10 * time.Millisecond, LeaseDuration: 2 * time.Second, Timeout: 3 * time.Second})
	submit(t, ln, "atascado", 3)
	waitStatus(t, h, "atascado", 5*time.Second, fsm.StatusProcessing)

	start := time.Now()
	ln.Close()
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("el apagado tardó %v; debía respetar el plazo de 200 ms", el)
	}
	job, _ := ln.Machine().Get("atascado")
	if job.Status != fsm.StatusProcessing || job.Lease == nil {
		t.Fatalf("el trabajo abandonado debía quedar con lease pendiente de vencer: %+v", job)
	}
}

// TestResultIsFetchedFromNodeThatHoldsIt: el resultado solo está en el líder. Un
// follower lo pide a su peer, lo verifica, lo guarda y lo sirve.
func TestResultIsFetchedFromNodeThatHoldsIt(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, ln := ac.leader()
	f := ac.otherThan(lid)

	_, id := ac.create(lid, validBody("res"), nil)
	blob := []byte("resultado que solo tiene el líder")
	sha := storage.Sum(blob)
	if err := ln.Blobs().PutVerified(sha, blob); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	claim, err := ln.Propose(fsm.ClaimJob{JobID: id, NodeID: string(lid), WorkerID: "w", At: now, LeaseDuration: time.Minute}, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ln.Propose(fsm.CompleteJob{JobID: id, Generation: claim.Generation, At: now, StatusCode: 200,
		Result: fsm.PayloadRef{SHA256: sha, Size: int64(len(blob))}}, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	ac.eventually(5*time.Second, "trabajo completado en el follower", func() bool {
		j, ok := ac.nodes[f].Machine().Get(id)
		return ok && j.Status == fsm.StatusCompleted
	})

	if ac.nodes[f].Blobs().Has(sha) {
		t.Fatal("precondición: el follower no debe tener el resultado")
	}
	code, body := ac.do(f, http.MethodGet, "/api/v1/requests/"+id+"/result", "", nil)
	if code != http.StatusOK || string(body) != string(blob) {
		t.Fatalf("resultado desde el follower = %d %q; se esperaba 200 con el blob", code, body)
	}
	if !ac.nodes[f].Blobs().Has(sha) {
		t.Fatal("el resultado obtenido debía quedar guardado en el follower")
	}
}

// TestFetchBlobRejectsWrongBytes: un peer que devuelve bytes distintos del
// checksum pedido se descarta, aunque responda 200.
func TestFetchBlobRejectsWrongBytes(t *testing.T) {
	good := []byte("contenido correcto")
	sha := storage.Sum(good)
	ca := testCA(t)
	serverCert := testNodeCert(t, ca, "peer")
	bad := tlsServer(t, ca, serverCert, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("contenido falsificado"))
	}))
	okSrv := tlsServer(t, ca, serverCert, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(good)
	}))
	client := mtlsClient(t, ca, testNodeCert(t, ca, "self"))
	host := func(s *httptest.Server) string { return strings.TrimPrefix(s.URL, "https://") }

	// Con un peer falso y otro correcto, el resultado es el correcto.
	data, err := FetchBlob(context.Background(), client, map[raft.ServerID]string{
		"bad": host(bad), "ok": host(okSrv),
	}, "self", sha)
	if err != nil || string(data) != string(good) {
		t.Fatalf("FetchBlob = %q, %v; se esperaba el contenido correcto del peer válido", data, err)
	}
	// Solo con el peer falso, no hay blob.
	if _, err := FetchBlob(context.Background(), client, map[raft.ServerID]string{"bad": host(bad)}, "self", sha); err != ErrBlobUnavailable {
		t.Fatalf("solo un peer falso: %v; se esperaba ErrBlobUnavailable", err)
	}
	// Un SHA mal formado no llega a la red.
	if _, err := FetchBlob(context.Background(), client, nil, "self", "../etc"); err == nil {
		t.Fatal("un SHA inválido debe rechazarse")
	}
}
