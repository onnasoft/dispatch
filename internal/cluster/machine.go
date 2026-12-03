package cluster

import (
	"io"
	"sync"
	"sync/atomic"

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
