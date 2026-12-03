package cluster

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/onnasoft/dispatch/internal/fsm"
)

// Executor ejecuta un trabajo ya reclamado. Debe respetar ctx: si el lease se
// pierde o el worker se para, ctx se cancela y el resultado se descarta.
type Executor interface {
	Execute(ctx context.Context, job fsm.Job) Result
}

// ExecutorFunc adapta una función a Executor.
type ExecutorFunc func(ctx context.Context, job fsm.Job) Result

// Execute llama a la función.
func (f ExecutorFunc) Execute(ctx context.Context, job fsm.Job) Result { return f(ctx, job) }

// Result es el resultado de un intento. Err vacío significa éxito.
//
// Si Err no está vacío y Body no es nil, el destino respondió con un código
// válido y el fallo es del destino (p. ej. un 404): la respuesta se guarda como
// resultado del trabajo fallido.
type Result struct {
	StatusCode int    // código HTTP recibido o 0 si no hubo respuesta
	Body       []byte // cuerpo de la respuesta; nil si no hubo respuesta o no se guarda
	Err        string // motivo del fallo
	Retryable  bool   // si es true y quedan intentos, el trabajo se reintenta con backoff
}

// Admitter decide si un trabajo puede reclamarse ahora, antes de pedir el lease.
// Si admite, devuelve la función que libera la plaza al terminar el intento. Así
// un host saturado no retiene plazas globales: sus trabajos se omiten.
type Admitter interface {
	Admit(job fsm.Job) (release func(), ok bool)
}

// claimBatch es cuántos candidatos se revisan en cada ciclo de reclamo.
const claimBatch = 128

// WorkerOptions configura un worker.
type WorkerOptions struct {
	WorkerID      string        // identificador del worker, para el historial de intentos
	Slots         int           // ejecuciones simultáneas por nodo (D-09)
	LeaseDuration time.Duration // duración del lease que concede cada reclamo
	Poll          time.Duration // cada cuánto busca trabajos reclamables
	Timeout       time.Duration // tiempo máximo para confirmar cada comando
	Admit         Admitter      // límite por host; nil significa sin límite adicional
}

// Worker reclama trabajos, los ejecuta y registra el resultado. Solo reclama
// cuando su nodo es el líder: los comandos de un follower se rechazan (D-02).
type Worker struct {
	node    *Node
	exec    Executor
	opt     WorkerOptions
	ctx     context.Context
	cancel  context.CancelFunc
	sem     chan struct{}
	stopped chan struct{}
	once    sync.Once
	runs    sync.WaitGroup // ejecuciones en curso

	// mu protege draining. Con él, fill no reclama mientras Drain cierra el paso,
	// así que runs.Add nunca se mezcla con runs.Wait.
	mu       sync.Mutex
	draining bool
}

// StartWorker arranca un worker sobre el nodo. Los valores cero usan defaults.
func (n *Node) StartWorker(exec Executor, opt WorkerOptions) *Worker {
	if opt.WorkerID == "" {
		opt.WorkerID = "worker-" + string(n.id)
	}
	if opt.Slots == 0 {
		opt.Slots = 4
	}
	if opt.LeaseDuration == 0 {
		opt.LeaseDuration = 30 * time.Second
	}
	if opt.Poll == 0 {
		opt.Poll = 100 * time.Millisecond
	}
	if opt.Timeout == 0 {
		opt.Timeout = 5 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &Worker{
		node:    n,
		exec:    exec,
		opt:     opt,
		ctx:     ctx,
		cancel:  cancel,
		sem:     make(chan struct{}, opt.Slots),
		stopped: make(chan struct{}),
	}
	n.addWorker(w)
	go w.loop()
	return w
}

// Stop para el worker. Las ejecuciones en curso se cancelan y se abandonan sin
// reportar resultado: es el mismo efecto que una caída. Su lease expira y el
// trabajo vuelve a quedar disponible (README, sección 8).
func (w *Worker) Stop() {
	w.once.Do(w.cancel)
	<-w.stopped
}

// Drain es el apagado ordenado. Deja de reclamar, espera hasta grace a las
// ejecuciones en curso (que siguen renovando su lease y pueden completarse) y,
// si no terminan, las abandona como Stop.
func (w *Worker) Drain(grace time.Duration) {
	w.mu.Lock()
	w.draining = true
	w.mu.Unlock()

	done := make(chan struct{})
	go func() {
		w.runs.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(grace):
	}
	w.Stop()
}

func (w *Worker) loop() {
	defer close(w.stopped)
	defer w.runs.Wait()
	t := time.NewTicker(w.opt.Poll)
	defer t.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-t.C:
			w.fill()
		}
	}
}

// fill reclama trabajos mientras haya huecos libres y el nodo sea el líder.
func (w *Worker) fill() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.draining {
		return
	}
	for w.ctx.Err() == nil && w.node.IsLeader() {
		select {
		case w.sem <- struct{}{}:
		default:
			return
		}
		job, gen, release, ok := w.claimOne()
		if !ok {
			<-w.sem
			return
		}
		w.runs.Add(1)
		go w.run(job, gen, release)
	}
}

// claimOne intenta reclamar uno de los trabajos locales reclamables. Antes de
// cada reclamo consulta al Admitter; si otro reclamo gana la carrera, el comando
// se rechaza y se prueba el siguiente.
func (w *Worker) claimOne() (fsm.Job, uint64, func(), bool) {
	for _, cand := range w.node.Machine().Claimable(time.Now().UTC(), claimBatch) {
		if w.ctx.Err() != nil {
			break
		}
		release := func() {}
		if w.opt.Admit != nil {
			rel, ok := w.opt.Admit.Admit(cand)
			if !ok {
				continue
			}
			release = rel
		}
		res, err := w.node.Propose(fsm.ClaimJob{
			JobID:         cand.ID,
			NodeID:        string(w.node.ID()),
			WorkerID:      w.opt.WorkerID,
			At:            time.Now().UTC(),
			LeaseDuration: w.opt.LeaseDuration,
		}, w.opt.Timeout)
		if err != nil {
			release()
			if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrNotLeader) {
				break
			}
			continue
		}
		job, ok := w.node.Machine().Get(cand.ID)
		if !ok {
			release()
			continue
		}
		w.node.metrics.QueueLatency.Observe(math.Max(0, time.Since(cand.AvailableAt).Seconds()))
		w.node.log.Debug("trabajo reclamado", "job_id", job.ID, "attempt", job.Attempts, "generation", res.Generation, "worker", w.opt.WorkerID)
		return job, res.Generation, release, true
	}
	return fsm.Job{}, 0, nil, false
}

// run ejecuta un trabajo reclamado mientras renueva su lease.
func (w *Worker) run(job fsm.Job, gen uint64, release func()) {
	w.node.metrics.ActiveWorkers.Inc()
	defer w.node.metrics.ActiveWorkers.Dec()
	defer w.runs.Done()
	defer func() { <-w.sem }()
	defer release()

	ctx, cancel := context.WithCancel(w.ctx)
	defer cancel()
	lost := make(chan struct{})
	go w.renew(ctx, cancel, job.ID, gen, lost)

	res := w.exec.Execute(ctx, job)
	cancel()

	if w.ctx.Err() != nil {
		return // parada: se abandona sin reportar; el lease expirará
	}
	select {
	case <-lost:
		return // el lease ya no es nuestro: el resultado no se acepta
	default:
	}
	w.finish(job, gen, res)
}

// renew renueva el lease cada tercio de su duración. Si la FSM rechaza la
// renovación (generación obsoleta, lease vencido, trabajo cancelado o nodo que
// ya no es líder), el trabajo ya no es nuestro: se cancela la ejecución.
func (w *Worker) renew(ctx context.Context, cancel context.CancelFunc, id string, gen uint64, lost chan struct{}) {
	t := time.NewTicker(w.opt.LeaseDuration / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		_, err := w.node.Propose(fsm.RenewLease{
			JobID:         id,
			Generation:    gen,
			At:            time.Now().UTC(),
			LeaseDuration: w.opt.LeaseDuration,
		}, w.opt.Timeout)
		if errors.Is(err, ErrUnavailable) {
			continue // sin quórum momentáneo: se reintenta antes de que venza el lease
		}
		if err != nil {
			w.node.log.Warn("lease perdido, se cancela la ejecución", "job_id", id, "generation", gen, "error", err)
			close(lost)
			cancel()
			return
		}
	}
}

// finish registra el resultado del intento:
//   - éxito: la respuesta se guarda como blob y se confirma CompleteJob;
//   - fallo recuperable con intentos restantes: RetryJob con backoff;
//   - fallo definitivo: FailJob, con la respuesta remota como resultado si la hubo.
//
// Un fallo al guardar el resultado es interno: se reintenta sin consumir el
// resultado (D-08).
func (w *Worker) finish(job fsm.Job, gen uint64, res Result) {
	now := time.Now().UTC()
	if res.Err == "" {
		if !validHTTPStatus(res.StatusCode) {
			w.finish(job, gen, Result{Err: fmt.Sprintf("código de estado inválido: %d", res.StatusCode)})
			return
		}
		sha, err := w.node.Blobs().Put(res.Body)
		if err != nil {
			w.finish(job, gen, Result{Err: "no se pudo guardar el resultado: " + err.Error(), Retryable: true})
			return
		}
		w.node.metrics.RequestsCompleted.Inc()
		w.node.log.Info("trabajo completado", "job_id", job.ID, "attempt", job.Attempts, "generation", gen, "status", res.StatusCode)
		w.propose(fsm.CompleteJob{
			JobID:      job.ID,
			Generation: gen,
			At:         now,
			StatusCode: res.StatusCode,
			Result:     fsm.PayloadRef{SHA256: sha, Size: int64(len(res.Body))},
		})
		return
	}

	if res.Retryable && job.Attempts < job.MaxAttempts {
		w.node.metrics.RequestsRetried.Inc()
		w.node.log.Info("reintento programado", "job_id", job.ID, "attempt", job.Attempts, "generation", gen, "status", res.StatusCode, "error", res.Err)
		avail := now.Add(Backoff(job.Attempts, w.node.timing.BackoffBase, w.node.timing.BackoffMax))
		w.propose(fsm.RetryJob{
			JobID:       job.ID,
			Generation:  gen,
			At:          now,
			AvailableAt: avail,
			StatusCode:  res.StatusCode,
			Error:       res.Err,
		})
		return
	}

	var ref fsm.PayloadRef
	if res.Body != nil && validHTTPStatus(res.StatusCode) {
		if sha, err := w.node.Blobs().Put(res.Body); err == nil {
			ref = fsm.PayloadRef{SHA256: sha, Size: int64(len(res.Body))}
		}
	}
	w.node.metrics.RequestsFailed.Inc()
	w.node.log.Info("trabajo fallido", "job_id", job.ID, "attempt", job.Attempts, "generation", gen, "status", res.StatusCode, "error", res.Err)
	w.propose(fsm.FailJob{
		JobID:      job.ID,
		Generation: gen,
		At:         now,
		StatusCode: res.StatusCode,
		Error:      res.Err,
		Result:     ref,
	})
}

// propose confirma un comando de fin de intento. Si el lease ya no es nuestro,
// la FSM lo rechaza y el resultado se descarta.
func (w *Worker) propose(cmd fsm.Command) {
	w.node.Propose(cmd, w.opt.Timeout)
}

// validHTTPStatus indica si code es un código HTTP válido (100–599).
func validHTTPStatus(code int) bool { return code >= 100 && code <= 599 }
