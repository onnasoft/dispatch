package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/metrics"
	"github.com/onnasoft/dispatch/internal/storage"
)

// ErrUnavailable indica que la propuesta no se pudo confirmar: sin líder, sin
// quórum o timeout. Si el timeout expira, la entrada puede haberse replicado y
// confirmarse después. El resultado es indeterminado, no fallido. Por eso los
// clientes deben reintentar con Idempotency-Key (D-07).
var ErrUnavailable = errors.New("cluster: sin líder o sin quórum")

// ErrNotLeader es el centinela de NotLeaderError.
var ErrNotLeader = errors.New("cluster: el nodo no es el líder")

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

// Timing agrupa los intervalos de mantenimiento y de reintento. El cero se
// sustituye por el valor de DefaultTiming.
type Timing struct {
	Maintenance time.Duration // período del sweeper del líder (leases vencidos, purga)
	PurgeEvery  time.Duration // cada cuánto se purgan las claves de idempotencia
	GCEvery     time.Duration // cada cuánto se recolectan blobs huérfanos
	Grace       time.Duration // periodo de gracia antes de borrar un blob sin referencia
	BackoffBase time.Duration // primer retardo de RetryJob y ExpireLease
	BackoffMax  time.Duration // tope del retardo
	Drain       time.Duration // tiempo que Close espera a los trabajos en curso
}

// DefaultTiming devuelve los valores de producción (README, secciones 7 y 8).
func DefaultTiming() Timing {
	return Timing{
		Maintenance: time.Second,
		PurgeEvery:  time.Minute,
		GCEvery:     10 * time.Minute,
		Grace:       time.Hour,
		BackoffBase: time.Second,
		BackoffMax:  time.Minute,
		Drain:       10 * time.Second,
	}
}

func (t Timing) withDefaults() Timing {
	d := DefaultTiming()
	if t.Maintenance == 0 {
		t.Maintenance = d.Maintenance
	}
	if t.PurgeEvery == 0 {
		t.PurgeEvery = d.PurgeEvery
	}
	if t.GCEvery == 0 {
		t.GCEvery = d.GCEvery
	}
	if t.Grace == 0 {
		t.Grace = d.Grace
	}
	if t.BackoffBase == 0 {
		t.BackoffBase = d.BackoffBase
	}
	if t.BackoffMax == 0 {
		t.BackoffMax = d.BackoffMax
	}
	if t.Drain == 0 {
		t.Drain = d.Drain
	}
	return t
}

// Options configura un nodo.
type Options struct {
	ID        raft.ServerID
	DataDir   string
	Transport raft.Transport
	// Tune permite ajustar la configuración de raft (tiempos, snapshots, log).
	// Puede ser nil.
	Tune func(*raft.Config)
	// Timing ajusta el mantenimiento y los reintentos. Los ceros usan valores de producción.
	Timing Timing
	// Sealer cifra los blobs en disco. Es obligatorio: no hay modo en claro.
	Sealer *storage.Sealer
	// Metrics recibe los contadores del nodo. Nil crea un conjunto propio.
	Metrics *metrics.Set
	// Logger recibe los logs estructurados. Nil usa el logger por defecto.
	Logger *slog.Logger
}

// Node es un miembro del cluster: raft, la FSM, el almacenamiento durable y los
// procesos de mantenimiento y de ejecución.
type Node struct {
	id      raft.ServerID
	r       *raft.Raft
	machine *Machine
	dir     *storage.Dir
	sealer  *storage.Sealer
	timing  Timing
	metrics *metrics.Set
	log     *slog.Logger

	// flush avisa al propagador de que hay escrituras confirmadas pendientes de
	// propagar a los followers. done para los procesos de fondo al cerrar.
	flush chan struct{}
	done  chan struct{}
	wg    sync.WaitGroup

	mu      sync.Mutex
	workers []*Worker

	closeOnce sync.Once
	closeErr  error
}

// Open arranca un nodo sobre su directorio de datos. Si el directorio ya tiene
// estado, raft lo recupera desde el último snapshot y el log.
func Open(opt Options) (*Node, error) {
	if opt.Sealer == nil {
		return nil, storage.ErrNoSealer
	}
	dir, err := storage.Open(opt.DataDir, opt.Sealer)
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
	n := &Node{
		id:      opt.ID,
		r:       r,
		machine: m,
		dir:     dir,
		sealer:  opt.Sealer,
		metrics: opt.Metrics,
		log:     opt.Logger,
		timing:  opt.Timing.withDefaults(),
		flush:   make(chan struct{}, 1),
		done:    make(chan struct{}),
	}
	n.wg.Add(2)
	go n.propagate()
	go n.maintain()
	if n.metrics == nil {
		n.metrics = metrics.New()
	}
	if n.log == nil {
		n.log = slog.Default()
	}
	n.log = n.log.With("node", string(opt.ID))
	n.metrics.Attach(n)
	return n, nil
}

// Metrics devuelve el conjunto de métricas del nodo.
func (n *Node) Metrics() *metrics.Set { return n.metrics }

// Pending devuelve los trabajos pendientes del estado local. Implementa metrics.State.
func (n *Node) Pending() int {
	p, _ := n.machine.Counts()
	return p
}

// Processing devuelve los trabajos en proceso del estado local.
func (n *Node) Processing() int {
	_, p := n.machine.Counts()
	return p
}

// BlobBytes devuelve los bytes de blobs en disco. Si falla la lectura, devuelve -1.
func (n *Node) BlobBytes() int64 {
	b, err := n.dir.Blobs.Size()
	if err != nil {
		return -1
	}
	return b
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
	defer n.wg.Done()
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

// disableBarrier desactiva el barrier. Solo lo usa el experimento que mide el
// atraso de los followers: no debe cambiarse en producción.
var disableBarrier = false

// scheduleFlush pide un barrier tras una escritura confirmada. No bloquea.
func (n *Node) scheduleFlush() {
	if disableBarrier {
		return
	}
	select {
	case n.flush <- struct{}{}:
	default: // ya hay un barrier pendiente que cubre esta escritura
	}
}

// maintain ejecuta el mantenimiento. Solo el líder expira leases y purga claves,
// porque son comandos de Raft. Todos los nodos recolectan sus blobs huérfanos.
func (n *Node) maintain() {
	defer n.wg.Done()
	tick := time.NewTicker(n.timing.Maintenance)
	defer tick.Stop()
	lastPurge := time.Now()
	lastGC := time.Now()
	for {
		select {
		case <-n.done:
			return
		case <-tick.C:
		}
		now := time.Now().UTC()
		if n.IsLeader() {
			n.expireLeases(now)
			if now.Sub(lastPurge) >= n.timing.PurgeEvery {
				n.propose(fsm.PurgeKeys{At: now})
				lastPurge = now
			}
		}
		if now.Sub(lastGC) >= n.timing.GCEvery {
			n.gcBlobs(now)
			lastGC = now
		}
	}
}

// expireLeases propone ExpireLease para cada lease vencido. El nuevo instante de
// disponibilidad usa backoff con jitter, calculado aquí y no en la FSM.
func (n *Node) expireLeases(now time.Time) {
	for _, j := range n.machine.Expired(now) {
		avail := now.Add(Backoff(j.Attempts, n.timing.BackoffBase, n.timing.BackoffMax))
		n.propose(fsm.ExpireLease{JobID: j.ID, Generation: j.Lease.Generation, At: now, AvailableAt: avail})
	}
}

// gcBlobs elimina los blobs sin referencia cuya última modificación es anterior
// al periodo de gracia.
func (n *Node) gcBlobs(now time.Time) {
	refs := n.machine.ReferencedBlobs()
	n.dir.Blobs.GC(func(sha string) bool { return refs[sha] }, now.Add(-n.timing.Grace))
}

// propose es para comandos de mantenimiento: ignora errores transitorios, que se
// reintentan en el siguiente ciclo.
func (n *Node) propose(cmd fsm.Command) {
	n.Propose(cmd, 2*time.Second)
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

// RemoveVoter quita un miembro de la configuración de raft. Solo lo acepta el
// líder. Tras la baja, el quórum se calcula sobre los miembros restantes: quitar
// votantes sin cuidado puede dejar al cluster sin quórum.
func (n *Node) RemoveVoter(id raft.ServerID, timeout time.Duration) error {
	return n.mapErr(n.r.RemoveServer(id, 0, timeout).Error())
}

// Members devuelve la configuración de raft actual.
func (n *Node) Members() ([]raft.Server, error) {
	f := n.r.GetConfiguration()
	if err := f.Error(); err != nil {
		return nil, err
	}
	return f.Configuration().Servers, nil
}

// Propose replica un comando y espera a que se aplique en la FSM del líder.
// Devuelve ErrUnavailable si no se confirma dentro de timeout, y NotLeaderError
// si este nodo no es el líder.
func (n *Node) Propose(cmd fsm.Command, timeout time.Duration) (fsm.ApplyResult, error) {
	res, _, err := n.ProposeIndex(cmd, timeout)
	return res, err
}

// ProposeIndex es Propose y además devuelve el índice del log donde quedó el
// comando confirmado. Es el token de consistencia: esperar a ese índice en otro
// nodo garantiza que el comando ya está aplicado allí (WaitApplied).
func (n *Node) ProposeIndex(cmd fsm.Command, timeout time.Duration) (fsm.ApplyResult, uint64, error) {
	data, err := encodeCommand(cmd)
	if err != nil {
		return fsm.ApplyResult{}, 0, err
	}
	// raft.Apply solo limita el encolado. Sin quórum, la entrada nunca se
	// confirma y el future bloquea, así que esperamos aquí con nuestro timeout.
	start := time.Now()
	f := n.r.Apply(data, timeout)
	done := make(chan error, 1)
	go func() { done <- f.Error() }()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			return fsm.ApplyResult{}, 0, n.mapErr(err)
		}
	case <-timer.C:
		return fsm.ApplyResult{}, 0, ErrUnavailable
	}
	n.scheduleFlush()
	n.metrics.CommitLatency.Observe(time.Since(start).Seconds())
	resp, ok := f.Response().(applyResponse)
	if !ok {
		return fsm.ApplyResult{}, 0, fmt.Errorf("cluster: respuesta inesperada %T", f.Response())
	}
	return resp.Result, f.Index(), resp.Err
}

// RegisterMember propone la dirección HTTP de un miembro. Solo debe llamarlo la
// capa HTTP tras comprobar que el certificado pertenece a ese miembro.
func (n *Node) RegisterMember(id, httpAddr string, timeout time.Duration) error {
	_, err := n.Propose(fsm.RegisterMember{ID: id, HTTPAddr: httpAddr}, timeout)
	return err
}

// RevokeAdmin propone la revocación de un serial de administrador.
func (n *Node) RevokeAdmin(serial string, timeout time.Duration) error {
	_, err := n.Propose(fsm.RevokeAdmin{Serial: serial}, timeout)
	return err
}

// AppliedIndex devuelve el último índice del log aplicado al estado de este nodo.
// No es el índice de raft: raft lo avanza al entregar el lote a la FSM.
func (n *Node) AppliedIndex() uint64 { return n.machine.Applied() }

// CommitIndex devuelve el índice de commit que este nodo conoce. Un follower lo
// aprende de los heartbeats del líder, así que puede ir por detrás.
func (n *Node) CommitIndex() uint64 {
	v, err := strconv.ParseUint(n.r.Stats()["commit_index"], 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// WaitApplied espera hasta que el estado de este nodo refleje todo el log hasta
// idx, o hasta que venza ctx. Es una espera acotada: nunca bloquea más allá de ctx.
func (n *Node) WaitApplied(ctx context.Context, idx uint64) error {
	for !n.reflects(idx) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
	return nil
}

// reflects dice si el estado local ya contiene todo el log hasta idx. raft avanza
// su índice aplicado al entregar el lote a la FSM, antes de que la FSM lo aplique,
// así que ese índice por sí solo no basta. Se comprueba el log: si raft ya entregó
// idx y entre lo aplicado por la máquina e idx no hay comandos, el estado está
// completo. Las entradas que no son comandos (no-op, configuración) no llegan a la
// FSM y no alteran el estado.
func (n *Node) reflects(idx uint64) bool {
	applied := n.machine.Applied()
	if applied >= idx {
		return true
	}
	if n.r.AppliedIndex() < idx {
		return false
	}
	var lg raft.Log
	for k := applied + 1; k <= idx; k++ {
		if err := n.dir.Logs.GetLog(k, &lg); err != nil {
			return false
		}
		if lg.Type == raft.LogCommand {
			return false
		}
	}
	return true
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

// ID devuelve el identificador de este nodo.
func (n *Node) ID() raft.ServerID { return n.id }

// Blobs devuelve el almacén de payloads de este nodo.
func (n *Node) Blobs() *storage.Blobs { return n.dir.Blobs }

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

// addWorker registra un worker para pararlo al cerrar el nodo.
func (n *Node) addWorker(w *Worker) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.workers = append(n.workers, w)
}

// Close es el apagado ordenado. Deja de reclamar trabajos, espera hasta
// Timing.Drain a que terminen los que están en curso, y después para raft y
// cierra el almacenamiento. Los trabajos que no terminan a tiempo se abandonan:
// su lease vence y otro nodo los reintenta.
func (n *Node) Close() error {
	var wg sync.WaitGroup
	for _, w := range n.snapshotWorkers() {
		wg.Add(1)
		go func(w *Worker) {
			defer wg.Done()
			w.Drain(n.timing.Drain)
		}(w)
	}
	wg.Wait()
	return n.shutdown()
}

// Abort simula una caída: para los workers sin esperar y sin reportar nada,
// y después para raft. Es lo que ocurre con un SIGKILL.
func (n *Node) Abort() error {
	for _, w := range n.snapshotWorkers() {
		w.Stop()
	}
	return n.shutdown()
}

func (n *Node) snapshotWorkers() []*Worker {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]*Worker(nil), n.workers...)
}

// shutdown para los procesos de fondo y raft, y cierra el almacenamiento. Es
// idempotente: una segunda llamada devuelve el mismo resultado.
func (n *Node) shutdown() error {
	n.closeOnce.Do(func() {
		close(n.done)
		n.wg.Wait()
		if err := n.r.Shutdown().Error(); err != nil {
			n.closeErr = err
			return
		}
		n.closeErr = n.dir.Close()
	})
	return n.closeErr
}

// Keyring devuelve una copia del keyring de cifrado de este nodo. Un peer que ha
// perdido el suyo lo pide por mTLS (FetchKeyring).
func (n *Node) Keyring() *storage.Keyring {
	return n.sealer.Keyring()
}
