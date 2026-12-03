package cluster

import (
	"errors"
	"fmt"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/storage"
)

// ErrUnavailable indica que la propuesta no se pudo confirmar: sin líder, sin
// quórum o timeout. Si el timeout expira, la entrada puede haberse replicado y
// confirmarse después. El resultado es indeterminado, no fallido. Por eso los
// clientes deben reintentar con Idempotency-Key (D-07).
var ErrUnavailable = errors.New("cluster: sin líder o sin quórum")

// NotLeaderError indica que este nodo no es el líder. Lleva la dirección del
// líder conocido, para reenviar la operación (D-02).
type NotLeaderError struct {
	Leader raft.ServerAddress
}

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("cluster: el nodo no es el líder (líder: %q)", e.Leader)
}

// Is permite comprobar errors.Is(err, ErrNotLeader) sin conocer el tipo.
func (e *NotLeaderError) Is(target error) bool { return target == ErrNotLeader }

// ErrNotLeader es el centinela de NotLeaderError.
var ErrNotLeader = errors.New("cluster: el nodo no es el líder")

// Options configura un nodo.
type Options struct {
	ID        raft.ServerID
	DataDir   string
	Transport raft.Transport
	// Tune permite ajustar la configuración de raft (tiempos, snapshots, log).
	// Puede ser nil.
	Tune func(*raft.Config)
}

// Node es un miembro del cluster: raft, la FSM y el almacenamiento durable.
type Node struct {
	r       *raft.Raft
	machine *Machine
	dir     *storage.Dir
}

// Open arranca un nodo sobre su directorio de datos. Si el directorio ya tiene
// estado, raft lo recupera desde el último snapshot y el log.
func Open(opt Options) (*Node, error) {
	dir, err := storage.Open(opt.DataDir)
	if err != nil {
		return nil, err
	}
	cfg := raft.DefaultConfig()
	cfg.LocalID = opt.ID
	if opt.Tune != nil {
		opt.Tune(cfg)
	}
	m := NewMachine()
	r, err := raft.NewRaft(cfg, m, dir.Logs, dir.Logs, dir.Snapshots, opt.Transport)
	if err != nil {
		dir.Close()
		return nil, err
	}
	return &Node{r: r, machine: m, dir: dir}, nil
}

// Bootstrap forma el cluster inicial con los servidores dados. Solo se llama
// una vez, en un nodo, con un directorio vacío.
func (n *Node) Bootstrap(servers []raft.Server) error {
	return n.r.BootstrapCluster(raft.Configuration{Servers: servers}).Error()
}

// AddVoter añade un votante. Solo lo acepta el líder.
func (n *Node) AddVoter(id raft.ServerID, addr raft.ServerAddress, timeout time.Duration) error {
	return n.mapErr(n.r.AddVoter(id, addr, 0, timeout).Error())
}

// Propose replica un comando y espera a que se aplique en la FSM del líder.
// Devuelve ErrUnavailable si no se confirma dentro de timeout, y NotLeaderError
// si este nodo no es el líder.
func (n *Node) Propose(cmd fsm.Command, timeout time.Duration) (fsm.ApplyResult, error) {
	data, err := encodeCommand(cmd)
	if err != nil {
		return fsm.ApplyResult{}, err
	}
	// raft.Apply solo limita el encolado. Sin quórum, la entrada nunca se
	// confirma y el future bloquea, así que esperamos aquí con nuestro timeout.
	f := n.r.Apply(data, timeout)
	done := make(chan error, 1)
	go func() { done <- f.Error() }()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			return fsm.ApplyResult{}, n.mapErr(err)
		}
	case <-timer.C:
		return fsm.ApplyResult{}, ErrUnavailable
	}
	resp, ok := f.Response().(applyResponse)
	if !ok {
		return fsm.ApplyResult{}, fmt.Errorf("cluster: respuesta inesperada %T", f.Response())
	}
	return resp.Result, resp.Err
}

// mapErr traduce los errores de raft a los de este paquete.
func (n *Node) mapErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost):
		return &NotLeaderError{Leader: n.r.Leader()}
	case errors.Is(err, raft.ErrEnqueueTimeout), errors.Is(err, raft.ErrRaftShutdown):
		return ErrUnavailable
	}
	return err
}

// Leader devuelve la dirección del líder conocido, o vacío si no hay.
func (n *Node) Leader() raft.ServerAddress { return n.r.Leader() }

// IsLeader indica si este nodo es el líder.
func (n *Node) IsLeader() bool { return n.r.State() == raft.Leader }

// Machine devuelve la FSM del nodo, para lecturas locales.
func (n *Node) Machine() *Machine { return n.machine }

// Close detiene raft y cierra el almacenamiento.
func (n *Node) Close() error {
	if err := n.r.Shutdown().Error(); err != nil {
		return err
	}
	return n.dir.Close()
}
