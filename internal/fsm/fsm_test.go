package fsm

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 2, 15, 0, 0, 0, time.UTC)

const leaseDur = 30 * time.Second

func req() PayloadRef { return PayloadRef{SHA256: "req-hash", Size: 42} }
func res() PayloadRef { return PayloadRef{SHA256: "res-hash", Size: 7} }

func mustApply(t *testing.T, s *State, cmd Command) ApplyResult {
	t.Helper()
	r, err := s.Apply(cmd)
	if err != nil {
		t.Fatalf("Apply(%T) error inesperado: %v", cmd, err)
	}
	return r
}

func mustJob(t *testing.T, s *State, id string) Job {
	t.Helper()
	j, ok := s.Get(id)
	if !ok {
		t.Fatalf("trabajo %s no existe", id)
	}
	return j
}

func createJob(t *testing.T, s *State, id string, maxAttempts int) {
	t.Helper()
	mustApply(t, s, CreateJob{JobID: id, At: t0, MaxAttempts: maxAttempts, Request: req()})
}

func claim(t *testing.T, s *State, id, worker string, at time.Time) uint64 {
	t.Helper()
	mustApply(t, s, ClaimJob{JobID: id, NodeID: "n1", WorkerID: worker, At: at, LeaseDuration: leaseDur})
	return mustJob(t, s, id).Generation
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func expectErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error = %v; se esperaba %v", err, target)
	}
}

// snapshot copia todos los trabajos y claves para comparar estados completos.
func snapshot(s *State) (map[string]Job, map[string]keyEntry) {
	jobs := make(map[string]Job, len(s.jobs))
	for id, j := range s.jobs {
		jobs[id] = cloneJob(j)
	}
	return jobs, maps.Clone(s.keys)
}

func TestCreateJobStartsPending(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)

	j := mustJob(t, s, "j1")
	if j.Status != StatusPending {
		t.Fatalf("status = %s; se esperaba pending", j.Status)
	}
	if !j.AvailableAt.Equal(t0) || j.Attempts != 0 || j.Lease != nil {
		t.Fatalf("estado inicial incorrecto: %+v", j)
	}
}

func TestCreateJobIdempotencyKeyReturnsExisting(t *testing.T) {
	s := NewState()
	first := mustApply(t, s, CreateJob{JobID: "j1", At: t0, MaxAttempts: 1, IdempotencyKey: "k", Fingerprint: "fp", Request: req()})
	if !first.Created {
		t.Fatal("la primera creación debe marcar Created=true")
	}

	again, err := s.Apply(CreateJob{JobID: "j2", At: t0, MaxAttempts: 1, IdempotencyKey: "k", Fingerprint: "fp", Request: req()})
	if err != nil {
		t.Fatalf("replay con la misma clave y huella devolvió error: %v", err)
	}
	if again.Created || again.JobID != "j1" {
		t.Fatalf("replay = %+v; se esperaba JobID j1 sin crear", again)
	}
	if s.Len() != 1 {
		t.Fatalf("Len = %d; el replay no debe crear trabajos", s.Len())
	}
}

func TestIdempotencyKeyWithDifferentFingerprintConflicts(t *testing.T) {
	s := NewState()
	mustApply(t, s, CreateJob{JobID: "j1", At: t0, MaxAttempts: 1, IdempotencyKey: "k", Fingerprint: "A", Request: req()})

	_, err := s.Apply(CreateJob{JobID: "j2", At: t0, MaxAttempts: 1, IdempotencyKey: "k", Fingerprint: "B", Request: req()})
	expectErr(t, err, ErrIdempotencyConflict)
	if s.Len() != 1 {
		t.Fatalf("Len = %d; el conflicto no debe crear trabajos", s.Len())
	}
}

func TestCreateJobRejectsInvalidAndDuplicate(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 1)

	cases := map[string]CreateJob{
		"id vacío":          {At: t0, MaxAttempts: 1, Request: req()},
		"max_attempts cero": {JobID: "x", At: t0, MaxAttempts: 0, Request: req()},
		"sin payload":       {JobID: "x", At: t0, MaxAttempts: 1},
		"sin instante":      {JobID: "x", MaxAttempts: 1, Request: req()},
		"clave sin huella":  {JobID: "x", At: t0, MaxAttempts: 1, IdempotencyKey: "k", Request: req()},
	}
	for name, cmd := range cases {
		if _, err := s.Apply(cmd); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("%s: error = %v; se esperaba ErrInvalidCommand", name, err)
		}
	}

	_, err := s.Apply(CreateJob{JobID: "j1", At: t0, MaxAttempts: 1, Request: req()})
	expectErr(t, err, ErrJobExists)
}

func TestGetReturnsDeepCopy(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)
	mustApply(t, s, CompleteJob{JobID: "j1", Generation: gen, At: t0.Add(time.Second), StatusCode: 200, Result: res()})

	j := mustJob(t, s, "j1")
	j.Result.SHA256 = "tampered"
	j.History[0].Outcome = "tampered"
	j.Status = StatusPending

	again := mustJob(t, s, "j1")
	if again.Result.SHA256 != res().SHA256 || again.History[0].Outcome != OutcomeCompleted || again.Status != StatusCompleted {
		t.Fatalf("modificar la copia alteró el estado interno: %+v", again)
	}
	if err := s.CheckInvariants(); err != nil {
		t.Fatalf("invariantes rotas tras modificar copias: %v", err)
	}
}

func TestGetLeaseIsIndependentOfState(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	claim(t, s, "j1", "w1", t0)

	j := mustJob(t, s, "j1")
	j.Lease.ExpiresAt = time.Time{}
	j.Lease.WorkerID = "intruso"

	if got := mustJob(t, s, "j1").Lease.WorkerID; got != "w1" {
		t.Fatalf("la copia del lease comparte memoria con el estado: WorkerID=%s", got)
	}
}

func TestClaimGrantsLeaseAndIncrementsGeneration(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)

	gen := claim(t, s, "j1", "w1", t0)
	j := mustJob(t, s, "j1")

	if j.Status != StatusProcessing || j.Attempts != 1 || gen != 1 {
		t.Fatalf("tras claim: status=%s attempts=%d gen=%d", j.Status, j.Attempts, gen)
	}
	if j.Lease == nil || j.Lease.WorkerID != "w1" || !j.Lease.ExpiresAt.Equal(t0.Add(leaseDur)) {
		t.Fatalf("lease incorrecto: %+v", j.Lease)
	}
	if len(j.History) != 1 || j.History[0].Outcome != "" {
		t.Fatalf("historial inicial incorrecto: %+v", j.History)
	}
}

func TestClaimRejectsNotReadyAndNonPending(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	claim(t, s, "j1", "w1", t0)

	_, err := s.Apply(ClaimJob{JobID: "j1", NodeID: "n2", WorkerID: "w2", At: t0, LeaseDuration: leaseDur})
	expectErr(t, err, ErrInvalidTransition)

	s = NewState()
	createJob(t, s, "j2", 3)
	mustApply(t, s, CancelJob{JobID: "j2", At: t0})
	_, err = s.Apply(ClaimJob{JobID: "j2", NodeID: "n1", WorkerID: "w1", At: t0, LeaseDuration: leaseDur})
	expectErr(t, err, ErrInvalidTransition)
}

func TestClaimRespectsRetryBackoff(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	claim(t, s, "j1", "w1", t0)
	next := t0.Add(time.Minute)
	mustApply(t, s, RetryJob{JobID: "j1", Generation: 1, At: t0.Add(time.Second), AvailableAt: next, StatusCode: 503, Error: "503"})

	_, err := s.Apply(ClaimJob{JobID: "j1", NodeID: "n1", WorkerID: "w1", At: next.Add(-time.Second), LeaseDuration: leaseDur})
	expectErr(t, err, ErrNotReady)

	claim(t, s, "j1", "w1", next)
	if mustJob(t, s, "j1").Attempts != 2 {
		t.Fatal("el segundo claim debe contar como segundo intento")
	}
}

// Backoff al expirar: el proponente fija AvailableAt y el claim debe esperar.
func TestExpireLeaseBackoffDelaysReclaim(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	expiry := t0.Add(leaseDur)
	next := expiry.Add(10 * time.Second)
	mustApply(t, s, ExpireLease{JobID: "j1", Generation: gen, At: expiry, AvailableAt: next})

	_, err := s.Apply(ClaimJob{JobID: "j1", NodeID: "n2", WorkerID: "w2", At: expiry.Add(5 * time.Second), LeaseDuration: leaseDur})
	expectErr(t, err, ErrNotReady)

	claim(t, s, "j1", "w2", next)
}

func TestExpireLeaseRejectsAvailableBeforeAt(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	_, err := s.Apply(ExpireLease{JobID: "j1", Generation: gen, At: t0.Add(leaseDur), AvailableAt: t0})
	expectErr(t, err, ErrInvalidCommand)
}

// Carrera: A obtiene el lease, expira, B lo reclama y A intenta seguir operando.
func TestStaleWorkerRejectedAfterReclaim(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)

	genA := claim(t, s, "j1", "A", t0)
	expiry := t0.Add(leaseDur)

	// A se retrasa; el lease vence y el sistema lo libera.
	mustApply(t, s, ExpireLease{JobID: "j1", Generation: genA, At: expiry, AvailableAt: expiry})
	if j := mustJob(t, s, "j1"); j.Status != StatusPending || !j.AvailableAt.Equal(expiry) {
		t.Fatalf("tras expirar: status=%s available=%s", j.Status, j.AvailableAt)
	}

	genB := claim(t, s, "j1", "B", expiry)
	if genB != genA+1 {
		t.Fatalf("generación B = %d; se esperaba %d", genB, genA+1)
	}

	later := expiry.Add(time.Second)
	_, err := s.Apply(CompleteJob{JobID: "j1", Generation: genA, At: later, StatusCode: 200, Result: res()})
	expectErr(t, err, ErrStaleGeneration)

	_, err = s.Apply(RenewLease{JobID: "j1", Generation: genA, At: later, LeaseDuration: leaseDur})
	expectErr(t, err, ErrStaleGeneration)

	// Un ExpireLease retrasado con la generación de A no debe afectar al lease de B.
	_, err = s.Apply(ExpireLease{JobID: "j1", Generation: genA, At: later.Add(time.Hour), AvailableAt: later.Add(time.Hour)})
	expectErr(t, err, ErrStaleGeneration)
	if j := mustJob(t, s, "j1"); j.Status != StatusProcessing || j.Lease.Generation != genB {
		t.Fatalf("ExpireLease obsoleto alteró el lease de B: %+v", j)
	}

	mustApply(t, s, CompleteJob{JobID: "j1", Generation: genB, At: later, StatusCode: 200, Result: res()})
	j := mustJob(t, s, "j1")
	if j.Status != StatusCompleted || j.Result == nil || *j.Result != res() {
		t.Fatalf("estado final incorrecto: %+v", j)
	}
	if len(j.History) != 2 ||
		j.History[0].Outcome != OutcomeLeaseExpired ||
		j.History[1].Outcome != OutcomeCompleted {
		t.Fatalf("historial incorrecto: %+v", j.History)
	}
}

func TestExpireLeaseRejectedBeforeDeadline(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	at := t0.Add(leaseDur - time.Nanosecond)
	_, err := s.Apply(ExpireLease{JobID: "j1", Generation: gen, At: at, AvailableAt: at})
	expectErr(t, err, ErrLeaseNotExpired)
}

// En el instante exacto de vencimiento, un worker ya no puede completar ni renovar.
func TestWorkerCannotActAtOrAfterDeadline(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)
	deadline := t0.Add(leaseDur)

	_, err := s.Apply(CompleteJob{JobID: "j1", Generation: gen, At: deadline, StatusCode: 200, Result: res()})
	expectErr(t, err, ErrLeaseExpired)

	_, err = s.Apply(RenewLease{JobID: "j1", Generation: gen, At: deadline, LeaseDuration: leaseDur})
	expectErr(t, err, ErrLeaseExpired)

	// El estado no cambió: el lease sigue asignado hasta que se expire.
	if j := mustJob(t, s, "j1"); j.Status != StatusProcessing || j.Lease == nil {
		t.Fatalf("rechazo alteró el estado: %+v", j)
	}
}

func TestRenewExtendsLease(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	at := t0.Add(10 * time.Second)
	mustApply(t, s, RenewLease{JobID: "j1", Generation: gen, At: at, LeaseDuration: leaseDur})
	if exp := mustJob(t, s, "j1").Lease.ExpiresAt; !exp.Equal(at.Add(leaseDur)) {
		t.Fatalf("ExpiresAt = %s; se esperaba %s", exp, at.Add(leaseDur))
	}
}

func TestExpireLeaseFailsWhenAttemptsExhausted(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 1)
	gen := claim(t, s, "j1", "w1", t0)

	at := t0.Add(leaseDur)
	mustApply(t, s, ExpireLease{JobID: "j1", Generation: gen, At: at, AvailableAt: at})
	j := mustJob(t, s, "j1")
	if j.Status != StatusFailed || j.LastError != "lease expired" {
		t.Fatalf("estado = %s error=%q; se esperaba failed", j.Status, j.LastError)
	}
}

func TestCompleteStoresResult(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	at := t0.Add(2 * time.Second)
	mustApply(t, s, CompleteJob{JobID: "j1", Generation: gen, At: at, StatusCode: 201, Result: res()})

	j := mustJob(t, s, "j1")
	if j.Status != StatusCompleted || j.ResultStatusCode != 201 || j.Lease != nil {
		t.Fatalf("estado incorrecto: %+v", j)
	}
	if h := j.History[0]; h.Duration != 2*time.Second || h.StatusCode != 201 || h.Outcome != OutcomeCompleted {
		t.Fatalf("intento incorrecto: %+v", h)
	}
}

func TestStatusCodeValidation(t *testing.T) {
	for _, code := range []int{0, 99, 600, 700} {
		s := NewState()
		createJob(t, s, "j1", 3)
		gen := claim(t, s, "j1", "w1", t0)
		_, err := s.Apply(CompleteJob{JobID: "j1", Generation: gen, At: t0.Add(time.Second), StatusCode: code, Result: res()})
		expectErr(t, err, ErrInvalidCommand)
	}

	for _, code := range []int{700, -1} {
		s := NewState()
		createJob(t, s, "j1", 3)
		gen := claim(t, s, "j1", "w1", t0)
		_, err := s.Apply(FailJob{JobID: "j1", Generation: gen, At: t0.Add(time.Second), StatusCode: code})
		expectErr(t, err, ErrInvalidCommand)
	}

	// 0 es válido en FailJob: error de transporte sin respuesta.
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)
	mustApply(t, s, FailJob{JobID: "j1", Generation: gen, At: t0.Add(time.Second), StatusCode: 0, Error: "timeout"})
	if j := mustJob(t, s, "j1"); j.Status != StatusFailed || j.LastError != "timeout" {
		t.Fatalf("FailJob con código 0 debería aceptarse: %+v", j)
	}
}

func TestRetryRequeuesUntilAttemptsExhausted(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 2)
	gen := claim(t, s, "j1", "w1", t0)

	mustApply(t, s, RetryJob{JobID: "j1", Generation: gen, At: t0, AvailableAt: t0.Add(time.Second), StatusCode: 503, Error: "503"})
	j := mustJob(t, s, "j1")
	if j.Status != StatusPending || j.Lease != nil || j.LastError != "503" {
		t.Fatalf("tras retry: %+v", j)
	}

	// Segundo intento: con max_attempts=2 es el último, así que su retry debe rechazarse.
	gen = claim(t, s, "j1", "w1", t0.Add(time.Second))
	_, err := s.Apply(RetryJob{JobID: "j1", Generation: gen, At: t0.Add(2 * time.Second), AvailableAt: t0.Add(3 * time.Second), StatusCode: 503})
	expectErr(t, err, ErrRetriesExhausted)

	// Tras rechazarlo, el trabajo sigue en processing con su lease.
	if j := mustJob(t, s, "j1"); j.Status != StatusProcessing || j.Attempts != 2 {
		t.Fatalf("rechazo alteró el estado: %+v", j)
	}
}

func TestRetryRejectsPastAvailability(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	_, err := s.Apply(RetryJob{JobID: "j1", Generation: gen, At: t0, AvailableAt: t0.Add(-time.Second)})
	expectErr(t, err, ErrInvalidCommand)
}

func TestFailJobTerminates(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	mustApply(t, s, FailJob{JobID: "j1", Generation: gen, At: t0, StatusCode: 404, Error: "not found"})
	j := mustJob(t, s, "j1")
	if j.Status != StatusFailed || j.ResultStatusCode != 404 || j.History[0].Outcome != OutcomeFailed {
		t.Fatalf("estado incorrecto: %+v", j)
	}
}

func TestCancelProcessingFencesWorker(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	mustApply(t, s, CancelJob{JobID: "j1", At: t0.Add(time.Second)})
	j := mustJob(t, s, "j1")
	if j.Status != StatusCancelled || j.Lease != nil || j.History[0].Outcome != OutcomeCancelled {
		t.Fatalf("tras cancelar: %+v", j)
	}

	_, err := s.Apply(CompleteJob{JobID: "j1", Generation: gen, At: t0.Add(2 * time.Second), StatusCode: 200, Result: res()})
	expectErr(t, err, ErrInvalidTransition)
}

func TestCancelPendingAndRejectTerminal(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	mustApply(t, s, CancelJob{JobID: "j1", At: t0})
	if j := mustJob(t, s, "j1"); j.Status != StatusCancelled || len(j.History) != 0 {
		t.Fatalf("cancelar pending: %+v", j)
	}

	_, err := s.Apply(CancelJob{JobID: "j1", At: t0})
	expectErr(t, err, ErrInvalidTransition)
}

// Ningún comando debe sacar a un trabajo de un estado terminal.
func TestTerminalStatesRejectEverything(t *testing.T) {
	setups := map[Status]func(*State){
		StatusCompleted: func(s *State) {
			gen := claim(t, s, "j1", "w1", t0)
			mustApply(t, s, CompleteJob{JobID: "j1", Generation: gen, At: t0, StatusCode: 200, Result: res()})
		},
		StatusFailed: func(s *State) {
			gen := claim(t, s, "j1", "w1", t0)
			mustApply(t, s, FailJob{JobID: "j1", Generation: gen, At: t0, StatusCode: 400})
		},
		StatusCancelled: func(s *State) {
			mustApply(t, s, CancelJob{JobID: "j1", At: t0})
		},
	}

	for status, setup := range setups {
		s := NewState()
		createJob(t, s, "j1", 3)
		setup(s)
		if got := mustJob(t, s, "j1").Status; got != status {
			t.Fatalf("setup dejó %s; se esperaba %s", got, status)
		}

		later := t0.Add(time.Hour)
		for name, cmd := range map[string]Command{
			"claim":    ClaimJob{JobID: "j1", NodeID: "n", WorkerID: "w", At: later, LeaseDuration: leaseDur},
			"renew":    RenewLease{JobID: "j1", Generation: 1, At: later, LeaseDuration: leaseDur},
			"expire":   ExpireLease{JobID: "j1", Generation: 1, At: later, AvailableAt: later},
			"complete": CompleteJob{JobID: "j1", Generation: 1, At: later, StatusCode: 200, Result: res()},
			"retry":    RetryJob{JobID: "j1", Generation: 1, At: later, AvailableAt: later, StatusCode: 503},
			"fail":     FailJob{JobID: "j1", Generation: 1, At: later, StatusCode: 500},
			"cancel":   CancelJob{JobID: "j1", At: later},
		} {
			if _, err := s.Apply(cmd); err == nil {
				t.Errorf("%s desde %s: no devolvió error", name, status)
			}
		}
		if got := mustJob(t, s, "j1").Status; got != status {
			t.Errorf("tras comandos rechazados el estado es %s; se esperaba %s", got, status)
		}
	}
}

func TestRejectedCommandLeavesStateUnchanged(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	beforeJobs, beforeKeys := snapshot(s)

	_, _ = s.Apply(ClaimJob{JobID: "j1", NodeID: "n1", WorkerID: "w1", At: t0, LeaseDuration: 0})
	_, _ = s.Apply(ClaimJob{JobID: "missing", NodeID: "n1", WorkerID: "w1", At: t0, LeaseDuration: leaseDur})

	afterJobs, afterKeys := snapshot(s)
	if !reflect.DeepEqual(beforeJobs, afterJobs) || !reflect.DeepEqual(beforeKeys, afterKeys) {
		t.Fatal("un comando rechazado cambió el estado")
	}
}

// Dos réplicas que aplican el mismo log deben quedar idénticas.
func TestDeterministicReplay(t *testing.T) {
	log := []Command{
		CreateJob{JobID: "a", At: t0, MaxAttempts: 2, IdempotencyKey: "k1", Fingerprint: "fp", Request: req()},
		CreateJob{JobID: "b", At: t0, MaxAttempts: 1, Request: req()},
		CreateJob{JobID: "c", At: t0, MaxAttempts: 1, IdempotencyKey: "k1", Fingerprint: "fp", Request: req()},
		ClaimJob{JobID: "a", NodeID: "n1", WorkerID: "w1", At: t0, LeaseDuration: leaseDur},
		ClaimJob{JobID: "b", NodeID: "n2", WorkerID: "w2", At: t0, LeaseDuration: leaseDur},
		ExpireLease{JobID: "a", Generation: 1, At: t0.Add(leaseDur), AvailableAt: t0.Add(leaseDur)},
		ExpireLease{JobID: "b", Generation: 1, At: t0.Add(leaseDur), AvailableAt: t0.Add(leaseDur)},
		ClaimJob{JobID: "a", NodeID: "n3", WorkerID: "w3", At: t0.Add(leaseDur), LeaseDuration: leaseDur},
		CompleteJob{JobID: "a", Generation: 2, At: t0.Add(leaseDur + time.Second), StatusCode: 200, Result: res()},
		CancelJob{JobID: "b", At: t0.Add(time.Minute)},
	}

	replica1, replica2 := NewState(), NewState()
	for _, cmd := range log {
		r1, err1 := replica1.Apply(cmd)
		r2, err2 := replica2.Apply(cmd)
		if !reflect.DeepEqual(r1, r2) || errString(err1) != errString(err2) {
			t.Fatalf("divergencia en %T: (%v,%v) vs (%v,%v)", cmd, r1, err1, r2, err2)
		}
	}
	j1, k1 := snapshot(replica1)
	j2, k2 := snapshot(replica2)
	if !reflect.DeepEqual(j1, j2) || !reflect.DeepEqual(k1, k2) {
		t.Fatal("las réplicas divergieron tras aplicar el mismo log")
	}
}

func TestCheckInvariantsDetectsCorruption(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	claim(t, s, "j1", "w1", t0)
	if err := s.CheckInvariants(); err != nil {
		t.Fatalf("estado válido marcado como corrupto: %v", err)
	}

	corruptions := map[string]func(j *Job){
		"intentos sobre el máximo": func(j *Job) { j.Attempts = j.MaxAttempts + 1; j.Generation = uint64(j.Attempts) },
		"processing sin lease":     func(j *Job) { j.Lease = nil },
		"generación desalineada":   func(j *Job) { j.Generation++ },
		"intento cerrado abierto":  func(j *Job) { j.History[0].Outcome = OutcomeCompleted },
	}
	for name, corrupt := range corruptions {
		s := NewState()
		createJob(t, s, "j1", 3)
		claim(t, s, "j1", "w1", t0)
		corrupt(s.jobs["j1"])
		if err := s.CheckInvariants(); err == nil {
			t.Errorf("%s: no se detectó la corrupción", name)
		}
	}
}

// Secuencias aleatorias con semilla fija. Tras cada comando comprueba invariantes,
// que los rechazos no cambien el estado y que los estados terminales y las
// generaciones no retrocedan. Después replica el mismo log en otra réplica.
func TestRandomSequencesKeepInvariantsAndAreDeterministic(t *testing.T) {
	counts := map[string]int{}
	for seed := uint64(1); seed <= 20; seed++ {
		cmds, errs, driver := runRandom(t, seed, 2000, counts)

		replica := NewState()
		for i, cmd := range cmds {
			_, err := replica.Apply(cmd)
			if errString(err) != errs[i] {
				t.Fatalf("seed %d, paso %d (%T): réplica dio %q, líder dio %q", seed, i, cmd, errString(err), errs[i])
			}
		}
		j1, k1 := snapshot(driver)
		j2, k2 := snapshot(replica)
		if !reflect.DeepEqual(j1, j2) || !reflect.DeepEqual(k1, k2) {
			t.Fatalf("seed %d: réplica divergió del líder", seed)
		}
	}

	// La prueba no debe ser vacía: cada tipo de comando debe haber sido aceptado alguna vez.
	for _, name := range []string{"fsm.CreateJob", "fsm.ClaimJob", "fsm.RenewLease", "fsm.ExpireLease", "fsm.CompleteJob", "fsm.RetryJob", "fsm.FailJob", "fsm.CancelJob"} {
		if counts[name] == 0 {
			t.Errorf("ningún %s fue aceptado en las secuencias aleatorias", name)
		}
	}
}

var (
	randIDs   = []string{"j1", "j2", "j3", "j4", "j5", "j6", "j7", "j8", "j9", "j10", "j11", "j12"}
	randKeys  = []string{"k1", "k2"}
	randFps   = []string{"fpA", "fpB"}
	randNodes = []string{"n1", "n2", "n3"}
	randCodes = []int{0, 200, 404, 503, 700}
)

func runRandom(t *testing.T, seed uint64, steps int, counts map[string]int) ([]Command, []string, *State) {
	t.Helper()
	r := rand.New(rand.NewPCG(seed, seed*2654435761))
	s := NewState()
	now := t0
	var cmds []Command
	var errs []string

	for step := 0; step < steps; step++ {
		now = now.Add(time.Duration(r.IntN(4000)) * time.Millisecond)
		cmd := nextRandom(r, s, now)
		cmds = append(cmds, cmd)

		beforeJobs, beforeKeys := snapshot(s)
		_, err := s.Apply(cmd)
		errs = append(errs, errString(err))

		if err == nil {
			counts[fmt.Sprintf("%T", cmd)]++
		} else {
			afterJobs, afterKeys := snapshot(s)
			if !reflect.DeepEqual(beforeJobs, afterJobs) || !reflect.DeepEqual(beforeKeys, afterKeys) {
				t.Fatalf("seed %d, paso %d: %T rechazado (%v) alteró el estado", seed, step, cmd, err)
			}
		}

		if err := s.CheckInvariants(); err != nil {
			t.Fatalf("seed %d, paso %d, tras %T: %v", seed, step, cmd, err)
		}

		afterJobs, _ := snapshot(s)
		for id, b := range beforeJobs {
			a, ok := afterJobs[id]
			if !ok {
				t.Fatalf("seed %d, paso %d: trabajo %s desapareció", seed, step, id)
			}
			if b.Status.Terminal() && a.Status != b.Status {
				t.Fatalf("seed %d, paso %d: %s salió de %s", seed, step, id, b.Status)
			}
			if a.Generation < b.Generation || a.Version < b.Version || a.Attempts < b.Attempts {
				t.Fatalf("seed %d, paso %d: %s retrocedió (gen %d→%d, versión %d→%d)",
					seed, step, id, b.Generation, a.Generation, b.Version, a.Version)
			}
		}
	}
	return cmds, errs, s
}

// nextRandom elige un comando válido o casi válido sobre el estado actual.
// Las generaciones mayoritariamente vienen del estado, para aceptar comandos reales
// y también obsoletos.
func nextRandom(r *rand.Rand, s *State, now time.Time) Command {
	id := randIDs[r.IntN(len(randIDs))]
	genv := uint64(r.IntN(4))
	if j, ok := s.Get(id); ok && r.IntN(10) < 8 {
		genv = j.Generation
	}
	dur := time.Duration(1+r.IntN(10)) * time.Second
	backoff := time.Duration(r.IntN(10000)) * time.Millisecond
	node := randNodes[r.IntN(len(randNodes))]
	code := randCodes[r.IntN(len(randCodes))]

	// La cancelación es rara para que los trabajos sigan vivos y se ejerciten
	// claim, expiración, reintentos y finalización.
	switch n := r.IntN(48); {
	case n < 4:
		key, fp := "", ""
		if r.IntN(2) == 0 {
			key = randKeys[r.IntN(len(randKeys))]
			fp = randFps[r.IntN(len(randFps))]
		}
		return CreateJob{JobID: id, At: now, MaxAttempts: 1 + r.IntN(3), IdempotencyKey: key, Fingerprint: fp, Request: req()}
	case n < 12:
		return ClaimJob{JobID: id, NodeID: node, WorkerID: "w-" + node, At: now, LeaseDuration: dur}
	case n < 13:
		return RenewLease{JobID: id, Generation: genv, At: now, LeaseDuration: dur}
	case n < 21:
		return ExpireLease{JobID: id, Generation: genv, At: now, AvailableAt: now.Add(backoff)}
	case n < 29:
		return CompleteJob{JobID: id, Generation: genv, At: now, StatusCode: code, Result: res()}
	case n < 35:
		return RetryJob{JobID: id, Generation: genv, At: now, AvailableAt: now.Add(backoff), StatusCode: code, Error: "e"}
	case n < 41:
		return FailJob{JobID: id, Generation: genv, At: now, StatusCode: code, Error: "f"}
	case n < 42:
		return CancelJob{JobID: id, At: now}
	default:
		return ClaimJob{JobID: id, NodeID: node, WorkerID: "w-" + node, At: now, LeaseDuration: dur}
	}
}

func TestUnknownCommandRejected(t *testing.T) {
	_, err := NewState().Apply(nil)
	expectErr(t, err, ErrInvalidCommand)
}

func TestClaimReturnsGeneration(t *testing.T) {
	s := NewState()
	createJob(t, s, "g", 3)
	r := mustApply(t, s, ClaimJob{JobID: "g", NodeID: "n", WorkerID: "w", At: t0, LeaseDuration: leaseDur})
	if r.Generation != 1 {
		t.Fatalf("Generation = %d; se esperaba 1", r.Generation)
	}
}

func TestPurgeKeysRemovesOnlyOldKeys(t *testing.T) {
	s := NewState()
	old := t0
	mustApply(t, s, CreateJob{JobID: "viejo", At: old, MaxAttempts: 1, IdempotencyKey: "k-viejo", Fingerprint: "f", Request: req()})
	fresh := t0.Add(IdempotencyRetention - time.Minute)
	mustApply(t, s, CreateJob{JobID: "nuevo", At: fresh, MaxAttempts: 1, IdempotencyKey: "k-nuevo", Fingerprint: "f", Request: req()})

	// Antes de 24 h no se purga nada.
	mustApply(t, s, PurgeKeys{At: fresh})
	if _, keys := snapshot(s); len(keys) != 2 {
		t.Fatalf("purga prematura: quedan %d claves", len(keys))
	}

	// Pasadas 24 h desde el primero, solo se purga su clave.
	mustApply(t, s, PurgeKeys{At: old.Add(IdempotencyRetention + time.Second)})
	_, keys := snapshot(s)
	if _, ok := keys["k-viejo"]; ok {
		t.Fatal("la clave vencida sigue reservada")
	}
	if _, ok := keys["k-nuevo"]; !ok {
		t.Fatal("la clave vigente se purgó")
	}
	// El trabajo sigue existiendo: solo se libera la clave.
	if _, ok := s.Get("viejo"); !ok {
		t.Fatal("la purga borró el trabajo")
	}
	if err := s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestPurgeKeysRejectsZeroTime(t *testing.T) {
	s := NewState()
	_, err := s.Apply(PurgeKeys{})
	expectErr(t, err, ErrInvalidCommand)
}

func TestFailJobKeepsRemoteResponse(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)
	ref := PayloadRef{SHA256: sha(t, "respuesta"), Size: 9}

	mustApply(t, s, FailJob{JobID: "j1", Generation: gen, At: t0, StatusCode: 404, Error: "respuesta del destino: 404", Result: ref})
	j := mustJob(t, s, "j1")
	if j.Status != StatusFailed || j.Result == nil || j.Result.SHA256 != ref.SHA256 || j.ResultStatusCode != 404 {
		t.Fatalf("un fallo con respuesta remota debe conservarla: %+v", j)
	}
}

func TestFailJobWithoutResponseHasNoResult(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	mustApply(t, s, FailJob{JobID: "j1", Generation: gen, At: t0, Error: "error de conexión"})
	if j := mustJob(t, s, "j1"); j.Result != nil {
		t.Fatalf("un fallo sin respuesta no debe tener resultado: %+v", j.Result)
	}
}

func TestFailJobRejectsResultWithoutHTTPStatus(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)
	gen := claim(t, s, "j1", "w1", t0)

	_, err := s.Apply(FailJob{JobID: "j1", Generation: gen, At: t0, StatusCode: 0, Error: "x", Result: PayloadRef{SHA256: sha(t, "x"), Size: 1}})
	if err == nil {
		t.Fatal("un resultado sin código HTTP debe rechazarse")
	}
}

func sha(t *testing.T, s string) string {
	t.Helper()
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestQueueLimitRejectsWithoutChangingState(t *testing.T) {
	s := NewState()
	create := func(id string) error {
		_, err := s.Apply(CreateJob{JobID: id, At: t0, MaxAttempts: 3, Request: PayloadRef{SHA256: sha(t, id), Size: 1}, MaxPending: 2})
		return err
	}
	if err := create("a"); err != nil {
		t.Fatal(err)
	}
	if err := create("b"); err != nil {
		t.Fatal(err)
	}
	if err := create("c"); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("tercer trabajo con límite 2: %v; se esperaba ErrQueueFull", err)
	}
	if s.Len() != 2 {
		t.Fatalf("un rechazo cambió el estado: %d trabajos", s.Len())
	}
}

func TestQueueLimitCountsOnlyPendingJobs(t *testing.T) {
	s := NewState()
	create := func(id string) error {
		_, err := s.Apply(CreateJob{JobID: id, At: t0, MaxAttempts: 3, Request: PayloadRef{SHA256: sha(t, id), Size: 1}, MaxPending: 2})
		return err
	}
	create("a")
	create("b")
	claim(t, s, "a", "w1", t0) // ya no está pendiente: libera plaza
	if err := create("c"); err != nil {
		t.Fatalf("con un trabajo en proceso debe caber otro: %v", err)
	}
}

func TestQueueLimitDoesNotBlockIdempotentReplay(t *testing.T) {
	s := NewState()
	fp := sha(t, "pedido")
	create := func(id, key string) (ApplyResult, error) {
		return s.Apply(CreateJob{JobID: id, At: t0, MaxAttempts: 3, IdempotencyKey: key, Fingerprint: fp, Request: PayloadRef{SHA256: sha(t, id), Size: 1}, MaxPending: 1})
	}
	first, err := create("a", "k1")
	if err != nil || !first.Created {
		t.Fatalf("primera creación: %+v, %v", first, err)
	}
	replay, err := create("b", "k1")
	if err != nil || replay.Created || replay.JobID != "a" {
		t.Fatalf("replay con la cola llena debe devolver el existente: %+v, %v", replay, err)
	}
}
