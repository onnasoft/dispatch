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

	// flush avisa al propagador de que hay escrituras confirmadas pendientes de
	// propagar a los followers. done para el propagador al cerrar.
	flush chan struct{}
	done  chan struct{}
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
	n := &Node{r: r, machine: m, dir: dir, flush: make(chan struct{}, 1), done: make(chan struct{})}
	go n.propagate()
	return n, nil
}

// propagate hace que los followers apliquen las escrituras confirmadas.
//
// En raft, el líder solo envía su commit_index dentro de un AppendEntries, y
// solo cuando añade entradas nuevas. Sin escrituras posteriores, el último
// comando confirmado no llega a aplicarse en los followers. Un barrier es una
// entrada del log que la FSM ignora: al añadirla, el líder envía el commit
// actualizado. El barrier no dispara otro barrier, así que no hay bucle.
// Varias escrituras seguidas comparten barrier.
func (n *Node) propagate() {
	for {
		select {
		case <-n.done:
			return
		case <-n.flush:
			if n.r.State() == raft.Leader {
				n.r.Barrier(5 * time.Second).Error()
			}
		}
	}
}

// scheduleFlush pide un barrier tras una escritura confirmada. No bloquea.
func (n *Node) scheduleFlush() {
	select {
	case n.flush <- struct{}{}:
	default: // ya hay un barrier pendiente que cubre esta escritura
	}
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
	n.scheduleFlush()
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

// LeaderID devuelve el id del líder conocido, o vacío si no hay.
func (n *Node) LeaderID() raft.ServerID {
	_, id := n.r.LeaderWithID()
	return id
}

// Stats devuelve las estadísticas internas de raft (índices, término, estado).
func (n *Node) Stats() map[string]string { return n.r.Stats() }

// IsLeader indica si este nodo es el líder.
func (n *Node) IsLeader() bool { return n.r.State() == raft.Leader }

// Machine devuelve la FSM del nodo, para lecturas locales.
func (n *Node) Machine() *Machine { return n.machine }

// Close detiene raft y cierra el almacenamiento.
func (n *Node) Close() error {
	close(n.done)
	if err := n.r.Shutdown().Error(); err != nil {
		return err
	}
	return n.dir.Close()
}
