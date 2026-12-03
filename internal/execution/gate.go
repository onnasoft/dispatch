package execution

import (
	"net/url"
	"strings"
	"sync"

	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/requests"
	"github.com/onnasoft/dispatch/internal/storage"
)

// maxHostCache acota la caché de SHA → host. Si se supera, se vacía: es solo
// una optimización, porque el host de un blob no cambia.
const maxHostCache = 100_000

// HostGate limita cuántos trabajos en curso puede tener cada host en este nodo
// (README, sección 10). Implementa cluster.Admitter. Un trabajo de un host
// saturado se omite antes de reclamarlo, así que no retiene plazas globales.
type HostGate struct {
	blobs *storage.Blobs
	limit int

	mu     sync.Mutex
	active map[string]int
	hosts  map[string]string // SHA del blob → hostname
}

// NewHostGate crea un gate con el límite de trabajos en curso por host.
func NewHostGate(blobs *storage.Blobs, perHost int) *HostGate {
	return &HostGate{
		blobs:  blobs,
		limit:  perHost,
		active: map[string]int{},
		hosts:  map[string]string{},
	}
}

// Admit reserva una plaza para el host del trabajo. Devuelve false si el host
// ya está al límite. La función devuelta libera la plaza; es segura de llamar
// varias veces.
func (g *HostGate) Admit(job fsm.Job) (func(), bool) {
	host := g.hostOf(job.Request.SHA256)

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active[host] >= g.limit {
		return nil, false
	}
	g.active[host]++

	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.active[host]--
			if g.active[host] == 0 {
				delete(g.active, host)
			}
		})
	}, true
}

// hostOf devuelve el hostname de la petición del blob. Si el blob no está
// disponible, usa un host vacío: esos trabajos comparten un cupo.
func (g *HostGate) hostOf(sha string) string {
	g.mu.Lock()
	h, ok := g.hosts[sha]
	g.mu.Unlock()
	if ok {
		return h
	}

	h = ""
	if blob, err := g.blobs.Get(sha); err == nil {
		if spec, err := requests.Decode(blob); err == nil {
			if u, err := url.Parse(spec.URL); err == nil {
				h = strings.ToLower(u.Hostname())
			}
		}
		g.mu.Lock()
		if len(g.hosts) >= maxHostCache {
			g.hosts = map[string]string{}
		}
		g.hosts[sha] = h
		g.mu.Unlock()
	}
	return h
}
