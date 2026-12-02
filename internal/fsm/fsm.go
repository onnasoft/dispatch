package fsm

import (
	"errors"
	"fmt"
	"time"
)

var (
	ErrInvalidCommand    = errors.New("comando inválido")
	ErrNotFound          = errors.New("trabajo no encontrado")
	ErrJobExists         = errors.New("el trabajo ya existe")
	ErrInvalidTransition = errors.New("transición no permitida")
	ErrNotReady          = errors.New("trabajo aún no disponible")
	ErrStaleGeneration   = errors.New("generación obsoleta")
	ErrLeaseExpired      = errors.New("lease vencido")
	ErrLeaseNotExpired   = errors.New("lease aún vigente")
	ErrRetriesExhausted  = errors.New("sin intentos restantes")
)

// ApplyResult describe el efecto de un comando.
type ApplyResult struct {
	JobID   string
	Created bool // false si CreateJob reutilizó una Idempotency-Key existente (D-07)
}

// State es la réplica de la FSM. Solo debe modificarse mediante Apply.
type State struct {
	jobs map[string]*Job
	keys map[string]string // IdempotencyKey -> JobID
}

// NewState devuelve un estado vacío.
func NewState() *State {
	return &State{
		jobs: make(map[string]*Job),
		keys: make(map[string]string),
	}
}

// Get devuelve una copia del trabajo. Modificarla no altera el estado.
func (s *State) Get(id string) (Job, bool) {
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	cp := *j
	cp.History = append([]Attempt(nil), j.History...)
	return cp, true
}

// Len devuelve el número de trabajos.
func (s *State) Len() int {
	return len(s.jobs)
}

// Apply aplica un comando. Si devuelve error, el estado no cambia.
func (s *State) Apply(cmd Command) (ApplyResult, error) {
	switch c := cmd.(type) {
	case CreateJob:
		return s.createJob(c)
	case ClaimJob:
		return ApplyResult{JobID: c.JobID}, s.claim(c)
	case RenewLease:
		return ApplyResult{JobID: c.JobID}, s.renew(c)
	case ExpireLease:
		return ApplyResult{JobID: c.JobID}, s.expire(c)
	case CompleteJob:
		return ApplyResult{JobID: c.JobID}, s.complete(c)
	case RetryJob:
		return ApplyResult{JobID: c.JobID}, s.retry(c)
	case FailJob:
		return ApplyResult{JobID: c.JobID}, s.fail(c)
	case CancelJob:
		return ApplyResult{JobID: c.JobID}, s.cancel(c)
	default:
		return ApplyResult{}, fmt.Errorf("%w: tipo %T", ErrInvalidCommand, cmd)
	}
}

func (s *State) createJob(c CreateJob) (ApplyResult, error) {
	if c.JobID == "" || c.MaxAttempts < 1 || c.Request.SHA256 == "" || c.At.IsZero() {
		return ApplyResult{}, fmt.Errorf("%w: CreateJob", ErrInvalidCommand)
	}
	if c.IdempotencyKey != "" {
		if id, ok := s.keys[c.IdempotencyKey]; ok {
			return ApplyResult{JobID: id, Created: false}, nil
		}
	}
	if _, ok := s.jobs[c.JobID]; ok {
		return ApplyResult{}, fmt.Errorf("%w: %s", ErrJobExists, c.JobID)
	}
	s.jobs[c.JobID] = &Job{
		ID:             c.JobID,
		Status:         StatusPending,
		MaxAttempts:    c.MaxAttempts,
		CreatedAt:      c.At,
		UpdatedAt:      c.At,
		AvailableAt:    c.At,
		Version:        1,
		IdempotencyKey: c.IdempotencyKey,
		Request:        c.Request,
	}
	if c.IdempotencyKey != "" {
		s.keys[c.IdempotencyKey] = c.JobID
	}
	return ApplyResult{JobID: c.JobID, Created: true}, nil
}

func (s *State) claim(c ClaimJob) error {
	if c.JobID == "" || c.NodeID == "" || c.WorkerID == "" || c.LeaseDuration <= 0 || c.At.IsZero() {
		return fmt.Errorf("%w: ClaimJob", ErrInvalidCommand)
	}
	j, err := s.lookup(c.JobID)
	if err != nil {
		return err
	}
	if j.Status != StatusPending {
		return fmt.Errorf("%w: %s está en %s", ErrInvalidTransition, j.ID, j.Status)
	}
	if c.At.Before(j.AvailableAt) {
		return fmt.Errorf("%w: %s disponible desde %s", ErrNotReady, j.ID, j.AvailableAt)
	}
	if j.Attempts >= j.MaxAttempts {
		return fmt.Errorf("%w: %s", ErrRetriesExhausted, j.ID)
	}

	j.Generation++
	j.Attempts++
	j.Status = StatusProcessing
	j.Lease = &Lease{
		NodeID:     c.NodeID,
		WorkerID:   c.WorkerID,
		ExpiresAt:  c.At.Add(c.LeaseDuration),
		Generation: j.Generation,
	}
	j.History = append(j.History, Attempt{
		Number:     j.Attempts,
		NodeID:     c.NodeID,
		WorkerID:   c.WorkerID,
		Generation: j.Generation,
		StartedAt:  c.At,
	})
	touch(j, c.At)
	return nil
}

func (s *State) renew(c RenewLease) error {
	if c.JobID == "" || c.LeaseDuration <= 0 || c.At.IsZero() {
		return fmt.Errorf("%w: RenewLease", ErrInvalidCommand)
	}
	j, err := s.owned(c.JobID, c.Generation)
	if err != nil {
		return err
	}
	if !leaseLive(j, c.At) {
		return fmt.Errorf("%w: %s", ErrLeaseExpired, j.ID)
	}
	j.Lease.ExpiresAt = c.At.Add(c.LeaseDuration)
	touch(j, c.At)
	return nil
}

func (s *State) expire(c ExpireLease) error {
	if c.JobID == "" || c.At.IsZero() {
		return fmt.Errorf("%w: ExpireLease", ErrInvalidCommand)
	}
	j, err := s.lookup(c.JobID)
	if err != nil {
		return err
	}
	if j.Status != StatusProcessing {
		return fmt.Errorf("%w: %s está en %s", ErrInvalidTransition, j.ID, j.Status)
	}
	if j.Lease == nil || j.Lease.Generation != c.Generation {
		return fmt.Errorf("%w: generación %d de %s", ErrStaleGeneration, c.Generation, j.ID)
	}
	if leaseLive(j, c.At) {
		return fmt.Errorf("%w: %s", ErrLeaseNotExpired, j.ID)
	}

	closeAttempt(j, c.At, OutcomeLeaseExpired, 0, "lease expired")
	j.LastError = "lease expired"
	if j.Attempts < j.MaxAttempts {
		j.Status = StatusPending
		j.AvailableAt = c.At
	} else {
		j.Status = StatusFailed
	}
	touch(j, c.At)
	return nil
}

func (s *State) complete(c CompleteJob) error {
	if c.JobID == "" || c.Result.SHA256 == "" || c.At.IsZero() {
		return fmt.Errorf("%w: CompleteJob", ErrInvalidCommand)
	}
	j, err := s.owned(c.JobID, c.Generation)
	if err != nil {
		return err
	}
	if !leaseLive(j, c.At) {
		return fmt.Errorf("%w: %s", ErrLeaseExpired, j.ID)
	}

	closeAttempt(j, c.At, OutcomeCompleted, c.StatusCode, "")
	result := c.Result
	j.Status = StatusCompleted
	j.Result = &result
	j.ResultStatusCode = c.StatusCode
	touch(j, c.At)
	return nil
}

func (s *State) retry(c RetryJob) error {
	if c.JobID == "" || c.At.IsZero() || c.AvailableAt.Before(c.At) {
		return fmt.Errorf("%w: RetryJob", ErrInvalidCommand)
	}
	j, err := s.owned(c.JobID, c.Generation)
	if err != nil {
		return err
	}
	if !leaseLive(j, c.At) {
		return fmt.Errorf("%w: %s", ErrLeaseExpired, j.ID)
	}
	if j.Attempts >= j.MaxAttempts {
		return fmt.Errorf("%w: %s", ErrRetriesExhausted, j.ID)
	}

	closeAttempt(j, c.At, OutcomeRetry, c.StatusCode, c.Error)
	j.Status = StatusPending
	j.AvailableAt = c.AvailableAt
	j.LastError = c.Error
	touch(j, c.At)
	return nil
}

func (s *State) fail(c FailJob) error {
	if c.JobID == "" || c.At.IsZero() {
		return fmt.Errorf("%w: FailJob", ErrInvalidCommand)
	}
	j, err := s.owned(c.JobID, c.Generation)
	if err != nil {
		return err
	}
	if !leaseLive(j, c.At) {
		return fmt.Errorf("%w: %s", ErrLeaseExpired, j.ID)
	}

	closeAttempt(j, c.At, OutcomeFailed, c.StatusCode, c.Error)
	j.Status = StatusFailed
	j.ResultStatusCode = c.StatusCode
	j.LastError = c.Error
	touch(j, c.At)
	return nil
}

func (s *State) cancel(c CancelJob) error {
	if c.JobID == "" || c.At.IsZero() {
		return fmt.Errorf("%w: CancelJob", ErrInvalidCommand)
	}
	j, err := s.lookup(c.JobID)
	if err != nil {
		return err
	}
	if j.Status.Terminal() {
		return fmt.Errorf("%w: %s está en %s", ErrInvalidTransition, j.ID, j.Status)
	}
	if j.Status == StatusProcessing {
		closeAttempt(j, c.At, OutcomeCancelled, 0, "cancelled")
	}
	j.Status = StatusCancelled
	touch(j, c.At)
	return nil
}

// lookup devuelve el trabajo almacenado (no una copia).
func (s *State) lookup(id string) (*Job, error) {
	j, ok := s.jobs[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return j, nil
}

// owned valida que el trabajo esté en processing y que la generación sea la vigente.
func (s *State) owned(id string, gen uint64) (*Job, error) {
	j, err := s.lookup(id)
	if err != nil {
		return nil, err
	}
	if j.Status != StatusProcessing {
		return nil, fmt.Errorf("%w: %s está en %s", ErrInvalidTransition, j.ID, j.Status)
	}
	if j.Lease == nil || j.Lease.Generation != gen {
		return nil, fmt.Errorf("%w: generación %d de %s", ErrStaleGeneration, gen, j.ID)
	}
	return j, nil
}

// leaseLive indica si el lease sigue vigente en el instante del comando.
// En el instante exacto de vencimiento ya está vencido.
func leaseLive(j *Job, at time.Time) bool {
	return at.Before(j.Lease.ExpiresAt)
}

// closeAttempt cierra el último intento y libera el lease.
func closeAttempt(j *Job, at time.Time, outcome Outcome, statusCode int, msg string) {
	a := &j.History[len(j.History)-1]
	a.FinishedAt = at
	a.Duration = at.Sub(a.StartedAt)
	a.StatusCode = statusCode
	a.Error = msg
	a.Outcome = outcome
	j.Lease = nil
}

func touch(j *Job, at time.Time) {
	j.Version++
	j.UpdatedAt = at
}
