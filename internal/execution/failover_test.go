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
	"github.com/onnasoft/dispatch/internal/storage"
)

// cluster3 son tres nodos con transporte en memoria, cada uno con su worker HTTP.
type cluster3 struct {
	t      *testing.T
	ids    []raft.ServerID
	nodes  map[raft.ServerID]*cluster.Node
	trs    map[raft.ServerID]*raft.InmemTransport
	addrs  map[raft.ServerID]raft.ServerAddress
	closed map[raft.ServerID]bool
	mu     sync.Mutex
}

func openCluster3(t *testing.T, pol Policy) *cluster3 {
	t.Helper()
	return openCluster3Wrap(t, pol, nil)
}

// openCluster3Wrap permite envolver el ejecutor de cada nodo, para detener la
// ejecución en un punto concreto del ciclo.
func openCluster3Wrap(t *testing.T, pol Policy, wrap func(raft.ServerID, cluster.Executor) cluster.Executor) *cluster3 {
	t.Helper()
	c := &cluster3{
		t:      t,
		ids:    []raft.ServerID{"n1", "n2", "n3"},
		nodes:  map[raft.ServerID]*cluster.Node{},
		trs:    map[raft.ServerID]*raft.InmemTransport{},
		addrs:  map[raft.ServerID]raft.ServerAddress{},
		closed: map[raft.ServerID]bool{},
	}
	for _, id := range c.ids {
		addr, tr := raft.NewInmemTransport("")
		c.addrs[id] = addr
		c.trs[id] = tr
	}
	for _, a := range c.ids {
		for _, b := range c.ids {
			if a != b {
				c.trs[a].Connect(c.addrs[b], c.trs[b])
			}
		}
	}
	sealer := testSealer(t)
	for _, id := range c.ids {
		n, err := cluster.Open(cluster.Options{Sealer: sealer,
			ID:        id,
			DataDir:   t.TempDir(),
			Transport: c.trs[id],
			Tune: func(cfg *raft.Config) {
				cfg.HeartbeatTimeout = 100 * time.Millisecond
				cfg.ElectionTimeout = 100 * time.Millisecond
				cfg.LeaderLeaseTimeout = 50 * time.Millisecond
				cfg.CommitTimeout = 5 * time.Millisecond
			},
			Timing: cluster.Timing{
				Maintenance: 50 * time.Millisecond,
				BackoffBase: 5 * time.Millisecond,
				BackoffMax:  20 * time.Millisecond,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = n
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.close(id)
		}
	})
	servers := []raft.Server{}
	for _, id := range c.ids {
		servers = append(servers, raft.Server{ID: id, Address: c.addrs[id]})
	}
	if err := c.nodes["n1"].Bootstrap(servers); err != nil {
		t.Fatal(err)
	}
	for _, id := range c.ids {
		self := id
		exec := NewExecutor(c.nodes[id].Blobs(), ExecutorOptions{
			AttemptTimeout: 10 * time.Second,
			Transport:      TransportOptions{Policy: pol},
			// Búsqueda de blobs en los demás nodos. En producción es HTTP a los peers.
			Fetch: func(ctx context.Context, sha string) ([]byte, error) {
				return c.fetchFrom(self, sha)
			},
		})
		var run cluster.Executor = exec
		if wrap != nil {
			run = wrap(id, exec)
		}
		c.nodes[id].StartWorker(run, cluster.WorkerOptions{
			Slots:         2,
			Poll:          10 * time.Millisecond,
			LeaseDuration: 300 * time.Millisecond,
			Timeout:       3 * time.Second,
			Admit:         NewHostGate(c.nodes[id].Blobs(), 2),
		})
	}
	return c
}

// close cierra un nodo una sola vez, con apagado ordenado.
func (c *cluster3) close(id raft.ServerID) {
	c.stop(id, false)
}

// stop para un nodo una sola vez: ordenado (Close) o abrupto (Abort).
func (c *cluster3) stop(id raft.ServerID, abort bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed[id] {
		return
	}
	c.closed[id] = true
	if abort {
		c.nodes[id].Abort()
	} else {
		c.nodes[id].Close()
	}
}

// fetchFrom busca un blob en los nodos vivos distintos de self.
func (c *cluster3) fetchFrom(self raft.ServerID, sha string) ([]byte, error) {
	for _, id := range c.alive() {
		if id == self {
			continue
		}
		if data, err := c.nodes[id].Blobs().Get(sha); err == nil {
			return data, nil
		}
	}
	return nil, storage.ErrBlobNotFound
}

// crash simula una caída: el nodo para sin avisar y deja de ser alcanzable.
func (c *cluster3) crash(id raft.ServerID) {
	c.t.Helper()
	c.stop(id, true)
	for _, other := range c.ids {
		if other != id {
			c.trs[other].Disconnect(c.addrs[id])
		}
	}
	c.trs[id].DisconnectAll()
}

func (c *cluster3) leader() raft.ServerID {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			c.mu.Lock()
			dead := c.closed[id]
			c.mu.Unlock()
			if !dead && c.nodes[id].IsLeader() {
				return id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no hay líder")
	return ""
}

func (c *cluster3) alive() []raft.ServerID {
	var out []raft.ServerID
	for _, id := range c.ids {
		c.mu.Lock()
		dead := c.closed[id]
		c.mu.Unlock()
		if !dead {
			out = append(out, id)
		}
	}
	return out
}

// TestFailoverWithRealHTTPExecution: el líder reclama un trabajo, empieza a
// ejecutarlo y cae a mitad. El lease vence, un nodo superviviente reclama con una
// generación nueva y completa el trabajo. El destino recibe dos peticiones (la
// semántica es at-least-once, D-08) y el historial registra ambos intentos.
func TestFailoverWithRealHTTPExecution(t *testing.T) {
	var hits atomic.Int64
	firstStarted := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			// Primera petición: se queda colgada hasta que el cliente la cancela.
			select {
			case firstStarted <- struct{}{}:
			default:
			}
			<-r.Context().Done()
			return
		}
		w.Write([]byte("completado tras la caída"))
	}))
	defer srv.Close()

	pol := Policy{Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}}
	c := openCluster3(t, pol)
	lid := c.leader()

	raw, _ := json.Marshal(requests.Input{Method: "GET", URL: srv.URL + "/trabajo"})
	p, err := requests.Parse(raw, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	// La réplica del payload existe en los tres nodos antes del 202, como deja
	// el protocolo de escritura cuando la petición se confirma.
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

	// El líder ejecuta: esperamos a que el destino reciba la primera petición.
	select {
	case <-firstStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("el líder no llegó a enviar la petición")
	}
	c.crash(lid)

	// Un superviviente debe completar el trabajo.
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
		t.Fatalf("primer intento: %+v; se esperaba lease vencido en el líder caído %s", first, lid)
	}
	if second.Outcome != fsm.OutcomeCompleted || second.NodeID == string(lid) {
		t.Fatalf("segundo intento: %+v; se esperaba completado en otro nodo", second)
	}
	if second.Generation <= first.Generation {
		t.Fatalf("la generación no avanzó: %d -> %d", first.Generation, second.Generation)
	}
	if n := hits.Load(); n != 2 {
		t.Fatalf("el destino recibió %d peticiones; at-least-once esperaba 2", n)
	}
	// El resultado está en el nodo que completó el trabajo.
	if job.Result == nil {
		t.Fatal("completado sin resultado")
	}
	for _, id := range c.alive() {
		if id == raft.ServerID(second.NodeID) {
			body, err := c.nodes[id].Blobs().Get(job.Result.SHA256)
			if err != nil || string(body) != "completado tras la caída" {
				t.Fatalf("resultado en %s: %q, %v", id, body, err)
			}
		}
	}
}

// TestLeaderWithoutRequestBlobFetchesFromPeer: el payload no está en el líder
// (por ejemplo, estaba caído cuando se replicó). Antes de ejecutar, el líder pide
// el blob a un peer, lo verifica y lo guarda, y completa el trabajo.
func TestLeaderWithoutRequestBlobFetchesFromPeer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("obtenido de un peer"))
	}))
	defer srv.Close()

	pol := Policy{Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}}
	c := openCluster3(t, pol)
	lid := c.leader()

	raw, _ := json.Marshal(requests.Input{Method: "GET", URL: srv.URL + "/x"})
	p, err := requests.Parse(raw, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range c.ids {
		if id == lid {
			continue // el líder no tiene el payload
		}
		if err := c.nodes[id].Blobs().PutVerified(p.SHA256, p.Blob); err != nil {
			t.Fatal(err)
		}
	}
	if c.nodes[lid].Blobs().Has(p.SHA256) {
		t.Fatal("precondición: el líder no debe tener el blob")
	}

	jobID := requests.NewID(time.Now().UTC())
	if _, err := c.nodes[lid].Propose(fsm.CreateJob{
		JobID: jobID, At: time.Now().UTC(), MaxAttempts: 3,
		Request: fsm.PayloadRef{SHA256: p.SHA256, Size: p.Size},
	}, 3*time.Second); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(15 * time.Second)
	var job fsm.Job
	for time.Now().Before(deadline) {
		if j, ok := c.nodes[lid].Machine().Get(jobID); ok && j.Status.Terminal() {
			job = j
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if job.Status != fsm.StatusCompleted {
		t.Fatalf("el líder sin blob debía completar el trabajo: %+v", job)
	}
	if len(job.History) != 1 || job.History[0].Outcome != fsm.OutcomeCompleted {
		t.Fatalf("historial: %+v; se esperaba un único intento completado", job.History)
	}
	if !c.nodes[lid].Blobs().Has(p.SHA256) {
		t.Fatal("el blob obtenido de un peer debía quedar guardado en el líder")
	}
}
