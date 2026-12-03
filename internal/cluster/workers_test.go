package cluster

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/storage"
)

var workerTiming = Timing{
	Maintenance: 50 * time.Millisecond,
	BackoffBase: 10 * time.Millisecond,
	BackoffMax:  50 * time.Millisecond,
}

// submit crea un trabajo directamente en el log, sin pasar por HTTP.
func submit(t *testing.T, n *Node, id string, maxAttempts int) {
	t.Helper()
	now := time.Now().UTC()
	_, err := n.Propose(fsm.CreateJob{
		JobID:       id,
		At:          now,
		MaxAttempts: maxAttempts,
		Request:     fsm.PayloadRef{SHA256: storage.Sum([]byte(id)), Size: int64(len(id))},
	}, 3*time.Second)
	if err != nil {
		t.Fatalf("CreateJob %s: %v", id, err)
	}
}

// waitStatus espera a que el trabajo llegue a uno de los estados indicados en el líder.
func waitStatus(t *testing.T, h *harness, id string, plazo time.Duration, want ...fsm.Status) fsm.Job {
	t.Helper()
	var job fsm.Job
	h.eventually(plazo, fmt.Sprintf("%s en %v", id, want), func() bool {
		_, ln := h.leader()
		j, ok := ln.Machine().Get(id)
		if !ok {
			return false
		}
		job = j
		for _, w := range want {
			if j.Status == w {
				return true
			}
		}
		return false
	})
	return job
}

func TestEachJobIsClaimedOnceAndCompletes(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.timing = workerTiming
	h.bootstrap()
	lid, ln := h.leader()

	// Workers en los tres nodos: solo el líder debe reclamar.
	exec := ExecutorFunc(func(ctx context.Context, job fsm.Job) Result {
		select {
		case <-time.After(time.Duration(rand.IntN(20)) * time.Millisecond):
		case <-ctx.Done():
		}
		return Result{StatusCode: 200, Body: []byte("ok " + job.ID)}
	})
	var workers []*Worker
	for _, id := range h.ids {
		workers = append(workers, h.nodes[id].StartWorker(exec, WorkerOptions{Slots: 3, Poll: 10 * time.Millisecond}))
	}
	defer func() {
		for _, w := range workers {
			w.Stop()
		}
	}()

	const n = 30
	for i := 0; i < n; i++ {
		submit(t, ln, fmt.Sprintf("job-%02d", i), 3)
	}
	h.eventually(20*time.Second, "30 trabajos completados", func() bool {
		done := 0
		for _, j := range ln.Machine().List() {
			if j.Status == fsm.StatusCompleted {
				done++
			}
		}
		return done == n
	})

	for _, j := range ln.Machine().List() {
		if len(j.History) != 1 || j.History[0].Generation != 1 {
			t.Fatalf("%s: historial %+v; se esperaba un único intento de generación 1", j.ID, j.History)
		}
		if j.Result == nil {
			t.Fatalf("%s completado sin resultado", j.ID)
		}
		body, err := ln.Blobs().Get(j.Result.SHA256)
		if err != nil || string(body) != "ok "+j.ID {
			t.Fatalf("%s: resultado %q, %v", j.ID, body, err)
		}
	}
	h.waitConvergedOn(n, []raft.ServerID{h.ids[0], h.ids[1], h.ids[2]})
	_ = lid
}

func TestAbandonedJobIsReclaimedAfterLeaseExpiry(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.timing = workerTiming
	h.bootstrap()
	_, ln := h.leader()

	// Worker A se cae a mitad de la ejecución: nunca reporta resultado.
	hang := ExecutorFunc(func(ctx context.Context, job fsm.Job) Result {
		<-ctx.Done()
		return Result{Err: "abandonado"}
	})
	a := ln.StartWorker(hang, WorkerOptions{WorkerID: "A", Slots: 1, LeaseDuration: 300 * time.Millisecond, Poll: 10 * time.Millisecond})
	submit(t, ln, "caido", 3)
	waitStatus(t, h, "caido", 10*time.Second, fsm.StatusProcessing)
	a.Stop() // caída: se abandona sin reportar

	// El lease vence; ExpireLease devuelve el trabajo a pendiente.
	waitStatus(t, h, "caido", 10*time.Second, fsm.StatusPending)

	// Un worker sano lo reclama con una generación nueva y lo completa.
	ok := ExecutorFunc(func(ctx context.Context, job fsm.Job) Result {
		return Result{StatusCode: 200, Body: []byte("rescatado")}
	})
	b := ln.StartWorker(ok, WorkerOptions{WorkerID: "B", Slots: 1, LeaseDuration: time.Second, Poll: 10 * time.Millisecond})
	defer b.Stop()
	job := waitStatus(t, h, "caido", 10*time.Second, fsm.StatusCompleted)

	if job.Generation != 2 || len(job.History) != 2 {
		t.Fatalf("generación %d, historial %+v; se esperaba generación 2 y dos intentos", job.Generation, job.History)
	}
	if job.History[0].Outcome != fsm.OutcomeLeaseExpired || job.History[1].Outcome != fsm.OutcomeCompleted {
		t.Fatalf("resultados de los intentos: %s, %s", job.History[0].Outcome, job.History[1].Outcome)
	}
	if job.History[0].WorkerID != "A" || job.History[1].WorkerID != "B" {
		t.Fatalf("workers del historial: %s, %s", job.History[0].WorkerID, job.History[1].WorkerID)
	}
}

func TestRetryableFailureRetriesUntilAttemptsRunOut(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.timing = workerTiming
	h.bootstrap()
	_, ln := h.leader()

	flaky := ExecutorFunc(func(ctx context.Context, job fsm.Job) Result {
		if job.Attempts < 3 {
			return Result{StatusCode: 503, Err: "temporal", Retryable: true}
		}
		return Result{StatusCode: 200, Body: []byte("por fin")}
	})
	w := ln.StartWorker(flaky, WorkerOptions{Slots: 1, Poll: 10 * time.Millisecond})
	defer w.Stop()

	submit(t, ln, "reintenta", 3)
	job := waitStatus(t, h, "reintenta", 15*time.Second, fsm.StatusCompleted)
	if job.Attempts != 3 || len(job.History) != 3 {
		t.Fatalf("intentos %d, historial %d; se esperaban 3", job.Attempts, len(job.History))
	}
	if job.History[0].Outcome != fsm.OutcomeRetry || job.History[2].Outcome != fsm.OutcomeCompleted {
		t.Fatalf("resultados: %s … %s", job.History[0].Outcome, job.History[2].Outcome)
	}
	// El backoff del reintento respeta el tope configurado.
	for i := 1; i < len(job.History); i++ {
		gap := job.History[i].StartedAt.Sub(job.History[i-1].FinishedAt)
		if gap < 0 || gap > 5*time.Second {
			t.Fatalf("separación entre intentos fuera de rango: %v", gap)
		}
	}
}

func TestNonRetryableFailureFailsImmediately(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.timing = workerTiming
	h.bootstrap()
	_, ln := h.leader()

	bad := ExecutorFunc(func(ctx context.Context, job fsm.Job) Result {
		return Result{StatusCode: 400, Err: "petición rechazada por el destino"}
	})
	w := ln.StartWorker(bad, WorkerOptions{Slots: 1, Poll: 10 * time.Millisecond})
	defer w.Stop()

	submit(t, ln, "falla", 3)
	job := waitStatus(t, h, "falla", 10*time.Second, fsm.StatusFailed)
	if job.Attempts != 1 || job.LastError == "" {
		t.Fatalf("intentos %d, error %q; se esperaba un intento con error", job.Attempts, job.LastError)
	}
}

func TestBackoffStaysWithinBoundsAndGrows(t *testing.T) {
	base, max := 100*time.Millisecond, 2*time.Second
	for attempt := 1; attempt <= 10; attempt++ {
		ceil := base << (attempt - 1)
		if ceil > max {
			ceil = max
		}
		for i := 0; i < 200; i++ {
			d := Backoff(attempt, base, max)
			if d < ceil/2 || d > ceil {
				t.Fatalf("intento %d: retardo %v fuera de [%v, %v]", attempt, d, ceil/2, ceil)
			}
		}
	}
	// Con jitter, dos cálculos iguales no deben coincidir siempre.
	same := 0
	for i := 0; i < 100; i++ {
		if Backoff(5, base, max) == Backoff(5, base, max) {
			same++
		}
	}
	if same == 100 {
		t.Fatal("el backoff no tiene jitter")
	}
}

func TestFailureKeepsRemoteResponse(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.timing = workerTiming
	h.bootstrap()
	_, ln := h.leader()

	notFound := ExecutorFunc(func(ctx context.Context, job fsm.Job) Result {
		return Result{StatusCode: 404, Body: []byte("no existe"), Err: "respuesta del destino: 404"}
	})
	w := ln.StartWorker(notFound, WorkerOptions{Slots: 1, Poll: 10 * time.Millisecond})
	defer w.Stop()

	submit(t, ln, "remoto", 3)
	job := waitStatus(t, h, "remoto", 10*time.Second, fsm.StatusFailed)
	if job.Result == nil || job.ResultStatusCode != 404 {
		t.Fatalf("un 404 debe quedar como resultado del trabajo fallido: %+v", job)
	}
	body, err := ln.Blobs().Get(job.Result.SHA256)
	if err != nil || string(body) != "no existe" {
		t.Fatalf("cuerpo guardado: %q, %v", body, err)
	}
}

// denyPrefix rechaza los trabajos cuyo ID empieza por "bloq" y admite el resto.
type denyPrefix struct{}

func (denyPrefix) Admit(job fsm.Job) (func(), bool) {
	if strings.HasPrefix(job.ID, "bloq") {
		return nil, false
	}
	return func() {}, true
}

func TestAdmitterDefersJobsWithoutBlockingOthers(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.timing = workerTiming
	h.bootstrap()
	_, ln := h.leader()

	ok := ExecutorFunc(func(ctx context.Context, job fsm.Job) Result {
		return Result{StatusCode: 200, Body: []byte("ok")}
	})
	w := ln.StartWorker(ok, WorkerOptions{Slots: 2, Poll: 10 * time.Millisecond, Admit: denyPrefix{}})
	defer w.Stop()

	submit(t, ln, "bloqueado", 3)
	submit(t, ln, "libre", 3)
	waitStatus(t, h, "libre", 10*time.Second, fsm.StatusCompleted)

	time.Sleep(100 * time.Millisecond) // varios ciclos de reclamo
	job, _ := ln.Machine().Get("bloqueado")
	if job.Status != fsm.StatusPending || len(job.History) != 0 {
		t.Fatalf("un trabajo no admitido no debe reclamarse: %+v", job)
	}
}
