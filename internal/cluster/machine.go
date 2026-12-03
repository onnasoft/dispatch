package cluster

import (
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
)

// applyResponse es lo que devuelve Apply al proponente local. Los errores de la
// FSM son deterministas: todos los nodos llegan al mismo resultado.
type applyResponse struct {
	Result fsm.ApplyResult
	Err    error
}

// Machine adapta fsm.State a raft.FSM. Raft llama a Apply, Snapshot y Restore
// desde goroutines distintas, así que el estado va protegido por un cerrojo.
type Machine struct {
	mu       sync.RWMutex
	state    *fsm.State
	restores atomic.Int64
}

var _ raft.FSM = (*Machine)(nil)

// NewMachine devuelve una FSM vacía.
func NewMachine() *Machine {
	return &Machine{state: fsm.NewState()}
}

// Apply aplica una entrada del log. Las entradas que no son comandos (de
// configuración o no-op de raft) no cambian el estado.
func (m *Machine) Apply(l *raft.Log) interface{} {
	if l.Type != raft.LogCommand {
		return applyResponse{}
	}
	cmd, err := decodeCommand(l.Data)
	if err != nil {
		return applyResponse{Err: err}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	res, err := m.state.Apply(cmd)
	return applyResponse{Result: res, Err: err}
}

// Snapshot captura el estado en este instante. La codificación se hace aquí,
// no en Persist, para que la captura sea consistente con el log.
func (m *Machine) Snapshot() (raft.FSMSnapshot, error) {
	b, err := m.Encode()
	if err != nil {
		return nil, err
	}
	return &machineSnapshot{data: b}, nil
}

// Restore reemplaza el estado con el contenido de un snapshot.
func (m *Machine) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	st, err := fsm.Restore(rc)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.state = st
	m.mu.Unlock()
	m.restores.Add(1)
	return nil
}

// Encode devuelve la codificación determinista del estado actual.
func (m *Machine) Encode() ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.EncodeSnapshot()
}

// Get devuelve una copia del trabajo. Es una lectura local: puede ir por detrás
// del líder si el nodo está atrasado.
func (m *Machine) Get(id string) (fsm.Job, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.Get(id)
}

// Len devuelve el número de trabajos del estado local.
func (m *Machine) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.Len()
}

// Claimable devuelve hasta limit trabajos pendientes, disponibles en at y con
// intentos restantes, ordenados por disponibilidad. Es una lectura local: el
// comando ClaimJob puede rechazarlo si otro nodo lo reclamó antes.
func (m *Machine) Claimable(at time.Time, limit int) []fsm.Job {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []fsm.Job
	for _, j := range m.state.List() {
		if j.Status == fsm.StatusPending && !at.Before(j.AvailableAt) && j.Attempts < j.MaxAttempts {
			out = append(out, j)
		}
	}
	sort.SliceStable(out, func(a, b int) bool { return out[a].AvailableAt.Before(out[b].AvailableAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

// Expired devuelve los trabajos en proceso cuyo lease ya venció en at.
func (m *Machine) Expired(at time.Time) []fsm.Job {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []fsm.Job
	for _, j := range m.state.List() {
		if j.Status == fsm.StatusProcessing && j.Lease != nil && !at.Before(j.Lease.ExpiresAt) {
			out = append(out, j)
		}
	}
	return out
}

// ReferencedBlobs devuelve los SHA-256 que referencian algún trabajo, como
// petición o como resultado.
func (m *Machine) ReferencedBlobs() map[string]bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	refs := map[string]bool{}
	for _, j := range m.state.List() {
		refs[j.Request.SHA256] = true
		if j.Result != nil {
			refs[j.Result.SHA256] = true
		}
	}
	return refs
}

// List devuelve copias de todos los trabajos, ordenadas por ID.
func (m *Machine) List() []fsm.Job {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.List()
}

// Restores cuenta cuántas veces se ha restaurado un snapshot en este nodo.
func (m *Machine) Restores() int64 { return m.restores.Load() }

type machineSnapshot struct {
	data []byte
}

func (s *machineSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *machineSnapshot) Release() {}

// Counts devuelve cuántos trabajos hay pendientes y en proceso en el estado local.
func (m *Machine) Counts() (pending, processing int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, j := range m.state.List() {
		switch j.Status {
		case fsm.StatusPending:
			pending++
		case fsm.StatusProcessing:
			processing++
		}
	}
	return pending, processing
}

// CheckInvariants verifica las propiedades de la FSM sobre el estado local.
func (m *Machine) CheckInvariants() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.CheckInvariants()
}
