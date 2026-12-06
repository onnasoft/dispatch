package cluster

import (
	"encoding/binary"
	"fmt"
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
	applied  atomic.Uint64 // último índice del log aplicado al estado
}

var _ raft.FSM = (*Machine)(nil)

// NewMachine devuelve una FSM vacía.
func NewMachine() *Machine {
	return &Machine{state: fsm.NewState()}
}

// Apply aplica una entrada del log. Las entradas que no son comandos (de
// configuración o no-op de raft) no cambian el estado.
func (m *Machine) Apply(l *raft.Log) interface{} {
	// El índice aplicado avanza en todas las entradas, también en las que no son
	// comandos, para que un índice de commit siempre sea alcanzable. Se actualiza
	// después de aplicar: quien ve el índice ya ve el efecto de la entrada. El
	// índice de raft no sirve para esto: avanza al entregar el lote a la FSM.
	if l.Type != raft.LogCommand {
		m.applied.Store(l.Index)
		return applyResponse{}
	}
	cmd, err := decodeCommand(l.Data)
	if err != nil {
		m.applied.Store(l.Index)
		return applyResponse{Err: err}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	res, err := m.state.Apply(cmd)
	m.applied.Store(l.Index)
	return applyResponse{Result: res, Err: err}
}

// Applied devuelve el índice del último log aplicado al estado de este nodo.
func (m *Machine) Applied() uint64 { return m.applied.Load() }

// Snapshot captura el estado en este instante. La codificación se hace aquí,
// no en Persist, para que la captura sea consistente con el log.
func (m *Machine) Snapshot() (raft.FSMSnapshot, error) {
	m.mu.RLock()
	b, err := m.state.EncodeSnapshot()
	idx := m.applied.Load()
	m.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	// Formato: índice aplicado (8 bytes, big endian) || estado.
	data := make([]byte, 8, 8+len(b))
	binary.BigEndian.PutUint64(data, idx)
	return &machineSnapshot{data: append(data, b...)}, nil
}

// Restore reemplaza el estado con el contenido de un snapshot.
func (m *Machine) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var hdr [8]byte
	if _, err := io.ReadFull(rc, hdr[:]); err != nil {
		return fmt.Errorf("cluster: snapshot sin índice: %w", err)
	}
	st, err := fsm.Restore(rc)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.state = st
	m.applied.Store(binary.BigEndian.Uint64(hdr[:]))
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

// AdminRevoked dice si un serial de administrador está revocado en el estado local.
func (m *Machine) AdminRevoked(serial string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.AdminRevoked(serial)
}

// HTTPAddrs devuelve las direcciones HTTP registradas de los miembros.
func (m *Machine) HTTPAddrs() map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.HTTPAddrs()
}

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
