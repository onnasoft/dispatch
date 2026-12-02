package fsm

import (
	"errors"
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
	first := mustApply(t, s, CreateJob{JobID: "j1", At: t0, MaxAttempts: 1, IdempotencyKey: "k", Request: req()})
	if !first.Created {
		t.Fatal("la primera creación debe marcar Created=true")
	}

	again, err := s.Apply(CreateJob{JobID: "j2", At: t0, MaxAttempts: 1, IdempotencyKey: "k", Request: req()})
	if err != nil {
		t.Fatalf("replay con la misma clave devolvió error: %v", err)
	}
	if again.Created || again.JobID != "j1" {
		t.Fatalf("replay = %+v; se esperaba JobID j1 sin crear", again)
	}
	if s.Len() != 1 {
		t.Fatalf("Len = %d; el replay no debe crear trabajos", s.Len())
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
	}
	for name, cmd := range cases {
		if _, err := s.Apply(cmd); !errors.Is(err, ErrInvalidCommand) {
			t.Errorf("%s: error = %v; se esperaba ErrInvalidCommand", name, err)
		}
	}

	_, err := s.Apply(CreateJob{JobID: "j1", At: t0, MaxAttempts: 1, Request: req()})
	expectErr(t, err, ErrJobExists)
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
	mustApply(t, s, RetryJob{JobID: "j1", Generation: 1, At: t0.Add(time.Second), AvailableAt: next, Error: "503"})

	_, err := s.Apply(ClaimJob{JobID: "j1", NodeID: "n1", WorkerID: "w1", At: next.Add(-time.Second), LeaseDuration: leaseDur})
	expectErr(t, err, ErrNotReady)

	claim(t, s, "j1", "w1", next)
	if mustJob(t, s, "j1").Attempts != 2 {
		t.Fatal("el segundo claim debe contar como segundo intento")
	}
}

// Carrera: A obtiene el lease, expira, B lo reclama y A intenta seguir operando.
func TestStaleWorkerRejectedAfterReclaim(t *testing.T) {
	s := NewState()
	createJob(t, s, "j1", 3)

	genA := claim(t, s, "j1", "A", t0)
	expiry := t0.Add(leaseDur)

	// A se retrasa; el lease vence y el sistema lo libera.
	mustApply(t, s, ExpireLease{JobID: "j1", Generation: genA, At: expiry})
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
	_, err = s.Apply(ExpireLease{JobID: "j1", Generation: genA, At: later.Add(time.Hour)})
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

	_, err := s.Apply(ExpireLease{JobID: "j1", Generation: gen, At: t0.Add(leaseDur - time.Nanosecond)})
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

	mustApply(t, s, ExpireLease{JobID: "j1", Generation: gen, At: t0.Add(leaseDur)})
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
	_, err := s.Apply(RetryJob{JobID: "j1", Generation: gen, At: t0.Add(2 * time.Second), AvailableAt: t0.Add(3 * time.Second)})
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

		for name, cmd := range map[string]Command{
			"claim":    ClaimJob{JobID: "j1", NodeID: "n", WorkerID: "w", At: t0.Add(time.Hour), LeaseDuration: leaseDur},
			"renew":    RenewLease{JobID: "j1", Generation: 1, At: t0.Add(time.Hour), LeaseDuration: leaseDur},
			"expire":   ExpireLease{JobID: "j1", Generation: 1, At: t0.Add(time.Hour)},
			"complete": CompleteJob{JobID: "j1", Generation: 1, At: t0.Add(time.Hour), Result: res()},
			"retry":    RetryJob{JobID: "j1", Generation: 1, At: t0.Add(time.Hour), AvailableAt: t0.Add(time.Hour)},
			"fail":     FailJob{JobID: "j1", Generation: 1, At: t0.Add(time.Hour)},
			"cancel":   CancelJob{JobID: "j1", At: t0.Add(time.Hour)},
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
	before, _ := s.Get("j1")

	_, _ = s.Apply(ClaimJob{JobID: "j1", NodeID: "n1", WorkerID: "w1", At: t0, LeaseDuration: 0})
	_, _ = s.Apply(ClaimJob{JobID: "missing", NodeID: "n1", WorkerID: "w1", At: t0, LeaseDuration: leaseDur})

	after, _ := s.Get("j1")
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("un comando rechazado cambió el estado:\nantes=%+v\ndespués=%+v", before, after)
	}
}

// Dos réplicas que aplican el mismo log deben quedar idénticas.
func TestDeterministicReplay(t *testing.T) {
	log := []Command{
		CreateJob{JobID: "a", At: t0, MaxAttempts: 2, IdempotencyKey: "k1", Request: req()},
		CreateJob{JobID: "b", At: t0, MaxAttempts: 1, Request: req()},
		CreateJob{JobID: "c", At: t0, MaxAttempts: 1, IdempotencyKey: "k1", Request: req()},
		ClaimJob{JobID: "a", NodeID: "n1", WorkerID: "w1", At: t0, LeaseDuration: leaseDur},
		ClaimJob{JobID: "b", NodeID: "n2", WorkerID: "w2", At: t0, LeaseDuration: leaseDur},
		ExpireLease{JobID: "a", Generation: 1, At: t0.Add(leaseDur)},
		ExpireLease{JobID: "b", Generation: 1, At: t0.Add(leaseDur)},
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
	if !reflect.DeepEqual(replica1.jobs, replica2.jobs) || !reflect.DeepEqual(replica1.keys, replica2.keys) {
		t.Fatal("las réplicas divergieron tras aplicar el mismo log")
	}
}

func TestUnknownCommandRejected(t *testing.T) {
	_, err := NewState().Apply(nil)
	expectErr(t, err, ErrInvalidCommand)
}
