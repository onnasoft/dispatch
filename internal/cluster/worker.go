package cluster

import (
	"context"
	"errors"
	"fmt"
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
type Result struct {
	StatusCode int    // código HTTP recibido o 0 si no hubo respuesta
	Body       []byte // cuerpo de la respuesta: se guarda como blob de resultado
	Err        string // motivo del fallo
	Retryable  bool   // si es true y quedan intentos, el trabajo se reintenta con backoff
}

// WorkerOptions configura un worker.
type WorkerOptions struct {
	WorkerID      string        // identificador del worker, para el historial de intentos
	Slots         int           // ejecuciones simultáneas por nodo (D-09)
	LeaseDuration time.Duration // duración del lease que concede cada reclamo
	Poll          time.Duration // cada cuánto busca trabajos reclamables
	Timeout       time.Duration // tiempo máximo para confirmar cada comando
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
	runs    sync.WaitGroup // ejecuciones en curso; solo el bucle hace Add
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
	for w.ctx.Err() == nil && w.node.IsLeader() {
		select {
		case w.sem <- struct{}{}:
		default:
			return
		}
		job, gen, ok := w.claimOne()
		if !ok {
			<-w.sem
			return
		}
		w.runs.Add(1)
		go w.run(job, gen)
	}
}

// claimOne intenta reclamar uno de los trabajos locales reclamables. Si otro
// reclamo gana la carrera, el comando se rechaza y se prueba el siguiente.
func (w *Worker) claimOne() (fsm.Job, uint64, bool) {
	for _, cand := range w.node.Machine().Claimable(time.Now().UTC(), 32) {
		if w.ctx.Err() != nil {
			break
		}
		res, err := w.node.Propose(fsm.ClaimJob{
			JobID:         cand.ID,
			NodeID:        string(w.node.ID()),
			WorkerID:      w.opt.WorkerID,
			At:            time.Now().UTC(),
			LeaseDuration: w.opt.LeaseDuration,
		}, w.opt.Timeout)
		if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrNotLeader) {
			break
		}
		if err != nil {
			continue
		}
		job, ok := w.node.Machine().Get(cand.ID)
		if !ok {
			continue
		}
		return job, res.Generation, true
	}
	return fsm.Job{}, 0, false
}

// run ejecuta un trabajo reclamado mientras renueva su lease.
func (w *Worker) run(job fsm.Job, gen uint64) {
	defer w.runs.Done()
	defer func() { <-w.sem }()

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
			close(lost)
			cancel()
			return
		}
	}
}

// finish registra el resultado del intento. Un fallo al guardar el resultado se
// registra como fallo del trabajo. Si el lease ya venció, la FSM lo rechaza.
func (w *Worker) finish(job fsm.Job, gen uint64, res Result) {
	now := time.Now().UTC()
	if res.Err == "" && !validStatus(res.StatusCode) {
		res.Err = fmt.Sprintf("código de estado inválido: %d", res.StatusCode)
	}
	if res.Err == "" {
		sha, err := w.node.Blobs().Put(res.Body)
		if err != nil {
			res.Err = "no se pudo guardar el resultado: " + err.Error()
		} else {
			w.node.Propose(fsm.CompleteJob{
				JobID:      job.ID,
				Generation: gen,
				At:         now,
				StatusCode: res.StatusCode,
				Result:     fsm.PayloadRef{SHA256: sha, Size: int64(len(res.Body))},
			}, w.opt.Timeout)
			return
		}
	}
	if res.Err == "" {
		res.Err = "error desconocido"
	}
	if res.Retryable && job.Attempts < job.MaxAttempts {
		avail := now.Add(Backoff(job.Attempts, w.node.timing.BackoffBase, w.node.timing.BackoffMax))
		w.node.Propose(fsm.RetryJob{
			JobID:       job.ID,
			Generation:  gen,
			At:          now,
			AvailableAt: avail,
			StatusCode:  res.StatusCode,
			Error:       res.Err,
		}, w.opt.Timeout)
		return
	}
	w.node.Propose(fsm.FailJob{
		JobID:      job.ID,
		Generation: gen,
		At:         now,
		StatusCode: res.StatusCode,
		Error:      res.Err,
	}, w.opt.Timeout)
}

// validStatus indica si code es un código HTTP válido (100–599), o 0 para
// fallos sin respuesta.
func validStatus(code int) bool { return code >= 100 && code <= 599 }
