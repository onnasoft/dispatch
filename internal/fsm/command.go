package fsm

import "time"

// Command es una operación que se propone a Raft y se aplica a la FSM.
// Cada comando incluye el instante At asignado por el proponente (D-04).
type Command interface {
	isCommand()
}

// CreateJob crea un trabajo pendiente (D-05: el ID lo genera el proponente).
//
// Si IdempotencyKey no está vacía, Fingerprint es obligatorio: hash canónico de
// la petición completa (método, URL, headers, cuerpo y opciones). Un replay con
// la misma clave pero otra huella se rechaza con ErrIdempotencyConflict (D-07).
type CreateJob struct {
	JobID          string
	At             time.Time
	MaxAttempts    int
	IdempotencyKey string // opcional (D-07)
	Fingerprint    string // obligatorio si hay IdempotencyKey
	Request        PayloadRef
	// MaxPending limita los trabajos pendientes. Si ya hay tantos, se rechaza
	// con ErrQueueFull. Cero significa sin límite. Una replay de Idempotency-Key
	// no cuenta: devuelve el trabajo existente aunque la cola esté llena.
	MaxPending int
}

// ClaimJob concede el lease de un trabajo pendiente y disponible.
type ClaimJob struct {
	JobID         string
	NodeID        string
	WorkerID      string
	At            time.Time
	LeaseDuration time.Duration
}

// RenewLease extiende el lease vigente si la generación coincide.
type RenewLease struct {
	JobID         string
	Generation    uint64
	At            time.Time
	LeaseDuration time.Duration
}

// ExpireLease libera un lease vencido. Solo se aplica si At >= ExpiresAt.
// AvailableAt es el instante del próximo intento (backoff con jitter, D-08),
// calculado por el proponente. Si no quedan intentos, el trabajo pasa a failed
// y AvailableAt se ignora, pero sigue debiendo ser >= At.
type ExpireLease struct {
	JobID       string
	Generation  uint64
	At          time.Time
	AvailableAt time.Time
}

// CompleteJob registra una respuesta remota recibida.
type CompleteJob struct {
	JobID      string
	Generation uint64
	At         time.Time
	StatusCode int
	Result     PayloadRef
}

// RetryJob programa un nuevo intento. Las políticas de qué es recuperable
// (D-08) las decide el worker antes de proponer el comando.
type RetryJob struct {
	JobID       string
	Generation  uint64
	At          time.Time
	AvailableAt time.Time
	StatusCode  int
	Error       string
}

// FailJob termina el trabajo sin más intentos. Si el destino llegó a responder
// (por ejemplo un 4xx), Result guarda esa respuesta. Si Result.SHA256 está
// vacío, el trabajo no tiene resultado (D-08).
type FailJob struct {
	JobID      string
	Generation uint64
	At         time.Time
	StatusCode int
	Error      string
	Result     PayloadRef
}

// CancelJob cancela un trabajo no terminal.
type CancelJob struct {
	JobID string
	At    time.Time
}

// PurgeKeys elimina las claves de idempotencia cuyo trabajo se creó hace más de
// IdempotencyRetention, medido con At (D-07).
type PurgeKeys struct {
	At time.Time
}

func (PurgeKeys) isCommand()   {}
func (CreateJob) isCommand()   {}
func (ClaimJob) isCommand()    {}
func (RenewLease) isCommand()  {}
func (ExpireLease) isCommand() {}
func (CompleteJob) isCommand() {}
func (RetryJob) isCommand()    {}
func (FailJob) isCommand()     {}
func (CancelJob) isCommand()   {}
