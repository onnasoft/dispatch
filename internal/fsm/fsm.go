package fsm

import (
	"errors"
	"fmt"
	"sort"
	"time"
)

var (
	ErrInvalidCommand      = errors.New("comando inválido")
	ErrNotFound            = errors.New("trabajo no encontrado")
	ErrJobExists           = errors.New("el trabajo ya existe")
	ErrInvalidTransition   = errors.New("transición no permitida")
	ErrNotReady            = errors.New("trabajo aún no disponible")
	ErrStaleGeneration     = errors.New("generación obsoleta")
	ErrLeaseExpired        = errors.New("lease vencido")
	ErrLeaseNotExpired     = errors.New("lease aún vigente")
	ErrRetriesExhausted    = errors.New("sin intentos restantes")
	ErrIdempotencyConflict = errors.New("Idempotency-Key reutilizada con una petición distinta")
	ErrQueueFull           = errors.New("cola llena: hay demasiados trabajos pendientes")
)

// IdempotencyRetention es el tiempo que una Idempotency-Key permanece reservada (D-07).
const IdempotencyRetention = 24 * time.Hour

// ApplyResult describe el efecto de un comando.
type ApplyResult struct {
	JobID      string
	Created    bool   // false si CreateJob reutilizó una Idempotency-Key existente (D-07)
	Generation uint64 // generación concedida por ClaimJob (fencing token)
}

// keyEntry asocia una clave de idempotencia con su trabajo y la huella de la petición original.
type keyEntry struct {
	JobID       string
	Fingerprint string
}

// State es la réplica de la FSM. Solo debe modificarse mediante Apply.
type State struct {
	jobs    map[string]*Job
	keys    map[string]keyEntry
	members map[string]string   // ID de miembro -> dirección HTTP
	revoked map[string]struct{} // seriales de administrador revocados
}

// NewState devuelve un estado vacío.
func NewState() *State {
	return &State{
		jobs:    make(map[string]*Job),
		keys:    make(map[string]keyEntry),
		members: make(map[string]string),
		revoked: make(map[string]struct{}),
	}
}

// Get devuelve una copia profunda del trabajo. Modificarla no altera el estado.
func (s *State) Get(id string) (Job, bool) {
	j, ok := s.jobs[id]
	if !ok {
		return Job{}, false
	}
	return cloneJob(j), true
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
		if err := s.claim(c); err != nil {
			return ApplyResult{JobID: c.JobID}, err
		}
		return ApplyResult{JobID: c.JobID, Generation: s.jobs[c.JobID].Generation}, nil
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
	case PurgeKeys:
		return ApplyResult{}, s.purgeKeys(c)
	case RegisterMember:
		return ApplyResult{}, s.registerMember(c)
	case RevokeAdmin:
		return ApplyResult{}, s.revokeAdmin(c)
	default:
		return ApplyResult{}, fmt.Errorf("%w: tipo %T", ErrInvalidCommand, cmd)
	}
}

func (s *State) createJob(c CreateJob) (ApplyResult, error) {
	if c.JobID == "" || c.MaxAttempts < 1 || c.Request.SHA256 == "" || c.At.IsZero() {
		return ApplyResult{}, fmt.Errorf("%w: CreateJob", ErrInvalidCommand)
	}
	if c.IdempotencyKey != "" {
		if c.Fingerprint == "" {
			return ApplyResult{}, fmt.Errorf("%w: CreateJob con clave sin huella", ErrInvalidCommand)
		}
		if e, ok := s.keys[c.IdempotencyKey]; ok {
			if e.Fingerprint != c.Fingerprint {
				return ApplyResult{}, fmt.Errorf("%w: clave %q", ErrIdempotencyConflict, c.IdempotencyKey)
			}
			return ApplyResult{JobID: e.JobID, Created: false}, nil
		}
	}
	if _, ok := s.jobs[c.JobID]; ok {
		return ApplyResult{}, fmt.Errorf("%w: %s", ErrJobExists, c.JobID)
	}
	// El límite se aplica dentro de la FSM, no en la API: así todos los nodos
	// aceptan o rechazan lo mismo, y dos creaciones simultáneas no lo superan.
	if c.MaxPending > 0 && s.countStatus(StatusPending) >= c.MaxPending {
		return ApplyResult{}, fmt.Errorf("%w: %d pendientes", ErrQueueFull, c.MaxPending)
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
		s.keys[c.IdempotencyKey] = keyEntry{JobID: c.JobID, Fingerprint: c.Fingerprint}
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
	if c.JobID == "" || c.At.IsZero() || c.AvailableAt.Before(c.At) {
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
		j.AvailableAt = c.AvailableAt
	} else {
		j.Status = StatusFailed
	}
	touch(j, c.At)
	return nil
}

func (s *State) complete(c CompleteJob) error {
	if c.JobID == "" || c.Result.SHA256 == "" || c.At.IsZero() || !validHTTPStatus(c.StatusCode) {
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
	if c.JobID == "" || c.At.IsZero() || c.AvailableAt.Before(c.At) || !validStatus(c.StatusCode) {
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
	if c.JobID == "" || c.At.IsZero() || !validStatus(c.StatusCode) {
		return fmt.Errorf("%w: FailJob", ErrInvalidCommand)
	}
	if c.Result.SHA256 != "" && !validHTTPStatus(c.StatusCode) {
		return fmt.Errorf("%w: FailJob con resultado requiere un código HTTP", ErrInvalidCommand)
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
	if c.Result.SHA256 != "" {
		result := c.Result
		j.Result = &result
	}
	j.ResultStatusCode = c.StatusCode
	j.LastError = c.Error
	touch(j, c.At)
	return nil
}

func (s *State) purgeKeys(c PurgeKeys) error {
	if c.At.IsZero() {
		return fmt.Errorf("%w: PurgeKeys", ErrInvalidCommand)
	}
	cutoff := c.At.Add(-IdempotencyRetention)
	for key, e := range s.keys {
		if j, ok := s.jobs[e.JobID]; ok && j.CreatedAt.Before(cutoff) {
			delete(s.keys, key)
		}
	}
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

// CheckInvariants verifica las propiedades que deben cumplirse tras cualquier
// secuencia de comandos aceptados. Devuelve el primer incumplimiento encontrado.
func (s *State) CheckInvariants() error {
	for id, j := range s.jobs {
		if err := checkJob(id, j); err != nil {
			return err
		}
	}
	for key, e := range s.keys {
		j, ok := s.jobs[e.JobID]
		if !ok {
			return fmt.Errorf("clave %q apunta a trabajo inexistente %s", key, e.JobID)
		}
		if j.IdempotencyKey != key {
			return fmt.Errorf("clave %q apunta a trabajo %s con clave %q", key, e.JobID, j.IdempotencyKey)
		}
	}
	return nil
}

func checkJob(id string, j *Job) error {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("trabajo %s: "+format, append([]any{id}, args...)...)
	}
	if j.ID != id {
		return fail("ID interno %s no coincide", j.ID)
	}
	if j.MaxAttempts < 1 || j.Attempts < 0 || j.Attempts > j.MaxAttempts {
		return fail("intentos %d fuera de rango (max %d)", j.Attempts, j.MaxAttempts)
	}
	if len(j.History) != j.Attempts {
		return fail("historial de %d intentos; attempts=%d", len(j.History), j.Attempts)
	}
	if j.Generation != uint64(j.Attempts) {
		return fail("generación %d != intentos %d", j.Generation, j.Attempts)
	}
	if j.Version < 1 {
		return fail("versión %d inválida", j.Version)
	}
	switch j.Status {
	case StatusPending, StatusProcessing, StatusCompleted, StatusFailed, StatusCancelled:
	default:
		return fail("estado %q desconocido", j.Status)
	}

	processing := j.Status == StatusProcessing
	if processing != (j.Lease != nil) {
		return fail("estado %s con lease=%v", j.Status, j.Lease != nil)
	}
	if processing {
		if j.Lease.Generation != j.Generation {
			return fail("generación de lease %d != %d", j.Lease.Generation, j.Generation)
		}
		if len(j.History) == 0 {
			return fail("processing sin intentos")
		}
	}
	if j.Status.Terminal() && j.Lease != nil {
		return fail("estado terminal %s con lease", j.Status)
	}
	if j.Status == StatusCompleted && j.Result == nil {
		return fail("completed sin resultado")
	}

	for i, a := range j.History {
		if a.Number != i+1 || a.Generation != uint64(i+1) {
			return fail("intento %d numerado %d con generación %d", i+1, a.Number, a.Generation)
		}
		last := i == len(j.History)-1
		if last && processing {
			if a.Outcome != "" {
				return fail("intento abierto con resultado %q", a.Outcome)
			}
		} else if a.Outcome == "" {
			return fail("intento %d cerrado sin resultado", a.Number)
		}
	}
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

// validHTTPStatus indica si el código es un estado HTTP válido (100–599).
func validHTTPStatus(code int) bool {
	return code >= 100 && code <= 599
}

// validStatus acepta 0 (error de transporte sin respuesta) o un estado HTTP válido.
func validStatus(code int) bool {
	return code == 0 || validHTTPStatus(code)
}

// cloneJob copia un trabajo sin compartir memoria con el original.
func cloneJob(j *Job) Job {
	cp := *j
	if j.Lease != nil {
		l := *j.Lease
		cp.Lease = &l
	}
	if j.Result != nil {
		r := *j.Result
		cp.Result = &r
	}
	cp.History = append([]Attempt(nil), j.History...)
	return cp
}

// List devuelve copias de todos los trabajos, ordenadas por ID.
func (s *State) List() []Job {
	ids := make([]string, 0, len(s.jobs))
	for id := range s.jobs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]Job, 0, len(ids))
	for _, id := range ids {
		out = append(out, cloneJob(s.jobs[id]))
	}
	return out
}

// countStatus cuenta los trabajos en un estado. Es O(n): se usa solo al crear.
func (s *State) countStatus(st Status) int {
	n := 0
	for _, j := range s.jobs {
		if j.Status == st {
			n++
		}
	}
	return n
}
