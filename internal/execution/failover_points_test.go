package execution

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/cluster"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/requests"
)

// victim marca al nodo que caerá y el punto exacto de su caída. Solo su primera
// ejecución se detiene; el resto pasa normal.
type victim struct {
	mu      sync.Mutex
	id      raft.ServerID
	armed   bool
	reached chan struct{}
}

func newVictim() *victim { return &victim{reached: make(chan struct{})} }

// fire devuelve true una sola vez, para la primera ejecución del nodo víctima.
func (v *victim) fire(id raft.ServerID) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.armed || id != v.id {
		return false
	}
	v.armed = false
	return true
}

// crashAt construye el wrapper que detiene la primera ejecución de la víctima en
// el punto indicado. Luego espera al cancelado del worker, que es la caída.
//   - beforeRequest: se detiene antes de llamar al destino.
//   - afterResponse: el destino responde, y el nodo cae antes de confirmar.
func crashAt(v *victim, afterResponse bool) func(raft.ServerID, cluster.Executor) cluster.Executor {
	return func(id raft.ServerID, e cluster.Executor) cluster.Executor {
		return cluster.ExecutorFunc(func(ctx context.Context, job fsm.Job) cluster.Result {
			if !v.fire(id) {
				return e.Execute(ctx, job)
			}
			if !afterResponse {
				close(v.reached)
				<-ctx.Done()
				return cluster.Result{Err: "cancelado"}
			}
			res := e.Execute(ctx, job)
			close(v.reached)
			<-ctx.Done()
			return res
		})
	}
}

// runCrashPoint arranca el cluster, crea un trabajo cuya víctima cae en el punto
// indicado y comprueba que un superviviente lo completa.
func runCrashPoint(t *testing.T, afterResponse bool) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write([]byte("ok"))
	}))
	defer srv.Close()

	v := newVictim()
	pol := Policy{Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}}
	c := openCluster3Wrap(t, pol, crashAt(v, afterResponse))
	lid := c.leader()
	v.mu.Lock()
	v.id, v.armed = lid, true
	v.mu.Unlock()

	raw, _ := json.Marshal(requests.Input{Method: "GET", URL: srv.URL + "/punto"})
	p, err := requests.Parse(raw, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range c.ids {
		if err := c.nodes[id].Blobs().PutVerified(p.SHA256, p.Blob); err != nil {
			t.Fatal(err)
		}
	}
	jobID := requests.NewID(time.Now().UTC())
	if _, err := c.nodes[lid].Propose(fsm.CreateJob{
		JobID: jobID, At: time.Now().UTC(), MaxAttempts: 3,
		Request: fsm.PayloadRef{SHA256: p.SHA256, Size: p.Size},
	}, 3*time.Second); err != nil {
		t.Fatal(err)
	}

	select {
	case <-v.reached:
	case <-time.After(10 * time.Second):
		t.Fatal("la víctima no llegó al punto de caída")
	}
	c.crash(lid)

	var job fsm.Job
	deadline := time.Now().Add(20 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatalf("el trabajo no se completó tras la caída: %+v", job)
		}
		newLeader := c.leader()
		if j, ok := c.nodes[newLeader].Machine().Get(jobID); ok && j.Status.Terminal() {
			job = j
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	if job.Status != fsm.StatusCompleted {
		t.Fatalf("estado final %s; se esperaba completed: %+v", job.Status, job)
	}
	if len(job.History) != 2 {
		t.Fatalf("historial de %d intentos; se esperaban 2: %+v", len(job.History), job.History)
	}
	first, second := job.History[0], job.History[1]
	if first.Outcome != fsm.OutcomeLeaseExpired || first.NodeID != string(lid) {
		t.Fatalf("primer intento: %+v; se esperaba lease vencido en la víctima", first)
	}
	if second.Outcome != fsm.OutcomeCompleted || second.NodeID == string(lid) {
		t.Fatalf("segundo intento: %+v; se esperaba completado en un superviviente", second)
	}
	// Antes de la caída, la víctima no había llegado al destino: el superviviente
	// es la única ejecución. Tras la respuesta, la víctima sí había llegado.
	want := int64(1)
	if afterResponse {
		want = 2
	}
	if n := hits.Load(); n != want {
		t.Fatalf("el destino recibió %d peticiones; se esperaban %d (at-least-once)", n, want)
	}
}

// TestCrashAfterClaimBeforeRequest: el líder reclama y cae antes de llamar al
// destino. El trabajo se ejecuta una sola vez, en el superviviente.
func TestCrashAfterClaimBeforeRequest(t *testing.T) {
	runCrashPoint(t, false)
}

// TestCrashAfterResponseBeforeCommit: el destino responde y el líder cae antes
// de confirmar. El resultado se pierde y el trabajo se repite: el destino recibe
// la petición dos veces, que es el coste de at-least-once (D-08).
func TestCrashAfterResponseBeforeCommit(t *testing.T) {
	runCrashPoint(t, true)
}
