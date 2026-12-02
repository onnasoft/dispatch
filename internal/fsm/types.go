// Package fsm implementa la máquina de estados determinista de los trabajos.
//
// Reglas (ver README.md, secciones 4 y 6; decisiones D-03, D-04 y D-08):
//   - Ninguna función lee el reloj del sistema ni genera valores aleatorios:
//     todo instante llega dentro del comando.
//   - Los comandos de un worker llevan la generación de su concesión. Si no
//     coincide con la vigente, se rechazan (fencing token).
//   - Los instantes de los comandos deben serializarse sin lectura monotónica
//     (usar UTC y time.Time sin monotonic clock) para que todas las réplicas
//     vean exactamente el mismo valor.
package fsm

import "time"

// Status es el estado de un trabajo.
type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
	StatusCancelled  Status = "cancelled"
)

// Terminal indica si el estado no admite más transiciones.
func (s Status) Terminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusCancelled
}

// Outcome describe cómo terminó un intento.
type Outcome string

const (
	OutcomeCompleted    Outcome = "completed"
	OutcomeRetry        Outcome = "retry"
	OutcomeFailed       Outcome = "failed"
	OutcomeLeaseExpired Outcome = "lease_expired"
	OutcomeCancelled    Outcome = "cancelled"
)

// PayloadRef referencia un blob direccionado por contenido (D-06).
// El contenido no vive en la FSM; solo su hash y tamaño.
type PayloadRef struct {
	SHA256 string
	Size   int64
}

// Lease es la concesión vigente de un trabajo en estado processing.
type Lease struct {
	NodeID     string
	WorkerID   string
	ExpiresAt  time.Time
	Generation uint64
}

// Attempt es el historial de una ejecución (README.md, sección 5).
// No guarda cuerpos HTTP.
type Attempt struct {
	Number     int
	NodeID     string
	WorkerID   string
	Generation uint64
	StartedAt  time.Time
	FinishedAt time.Time
	Duration   time.Duration
	StatusCode int
	Error      string
	Outcome    Outcome
}

// Job es el estado replicado de un trabajo.
type Job struct {
	ID               string
	Status           Status
	Attempts         int
	MaxAttempts      int
	CreatedAt        time.Time
	UpdatedAt        time.Time
	AvailableAt      time.Time
	Lease            *Lease
	Generation       uint64 // última generación emitida; sobrevive a la pérdida del lease
	Version          uint64
	IdempotencyKey   string
	Request          PayloadRef
	Result           *PayloadRef
	ResultStatusCode int
	LastError        string
	History          []Attempt
}
