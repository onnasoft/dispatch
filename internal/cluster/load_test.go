package cluster

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestLoadAPI mide la latencia de POST y de consulta en un cluster de tres nodos
// con la API HTTPS real. Solo corre con DISPATCH_LOAD=1; DISPATCH_LOAD_N y
// DISPATCH_LOAD_C fijan el número de peticiones y la concurrencia.
//
// Atención: el transporte raft es en memoria y no hay red entre nodos. Las cifras
// miden el coste de la API, la replicación del log y el cifrado HTTPS en este
// equipo. No son las de un despliegue real (sección 17).
func TestLoadAPI(t *testing.T) {
	if os.Getenv("DISPATCH_LOAD") != "1" {
		t.Skip("prueba de carga: DISPATCH_LOAD=1 para ejecutarla")
	}
	total := envInt(t, "DISPATCH_LOAD_N", 2000)
	conc := envInt(t, "DISPATCH_LOAD_C", 16)
	// DISPATCH_LOAD_TOKEN=1: el GET envía X-Dispatch-Min-Index con el índice del POST.
	useToken := os.Getenv("DISPATCH_LOAD_TOKEN") == "1"

	ac := newAPICluster(t, Timing{})
	ac.leader() // la elección tarda: no se carga hasta que hay líder
	ids := ac.ids

	var (
		mu       sync.Mutex
		posts    []time.Duration
		gets     []time.Duration
		failed   atomic.Int64
		stale    atomic.Int64
		next     atomic.Int64
		sample   string
		sampleMu sync.Mutex
		wg       sync.WaitGroup
	)
	start := time.Now()
	for w := 0; w < conc; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for {
				i := next.Add(1)
				if i > int64(total) {
					return
				}
				via := ids[rng.Intn(len(ids))]
				t0 := time.Now()
				var (
					code int
					body []byte
					hdr  map[string]string
				)
				if useToken {
					resp, b := ac.rawDo(via, http.MethodPost, "/api/v1/requests", validBody(fmt.Sprintf("load-%d", i)), nil)
					code, body = resp.StatusCode, b
					if idx := resp.Header.Get(IndexHeader); idx != "" {
						hdr = map[string]string{MinIndexHeader: idx}
					}
				} else {
					code, body = ac.do(via, http.MethodPost, "/api/v1/requests", validBody(fmt.Sprintf("load-%d", i)), nil)
				}
				d := time.Since(t0)
				if code != http.StatusAccepted {
					failed.Add(1)
					sampleMu.Lock()
					sample = fmt.Sprintf("%d %s", code, body)
					sampleMu.Unlock()
					continue
				}
				var cr CreateResponse
				json.Unmarshal(body, &cr)
				t1 := time.Now()
				c2, _ := ac.do(via, http.MethodGet, "/api/v1/requests/"+cr.ID, "", hdr)
				g := time.Since(t1)
				switch c2 {
				case http.StatusOK:
				case http.StatusNotFound:
					// Lectura local que aún no ha aplicado la entrada: es esperable
					// justo después del 202 en un follower. Se cuenta aparte.
					stale.Add(1)
				default:
					failed.Add(1)
				}
				mu.Lock()
				posts = append(posts, d)
				gets = append(gets, g)
				mu.Unlock()
			}
		}(int64(w) + 1)
	}
	wg.Wait()
	elapsed := time.Since(start)

	if n := failed.Load(); n > 0 {
		t.Fatalf("%d peticiones fallaron de %d; ejemplo: %s", n, total, sample)
	}
	t.Logf("peticiones: %d, concurrencia: %d, duración: %s, throughput: %.0f POST/s",
		total, conc, elapsed.Round(time.Millisecond), float64(total)/elapsed.Seconds())
	t.Logf("POST (aceptación, 202): %s", percentiles(posts))
	t.Logf("GET (consulta de estado): %s", percentiles(gets))
	t.Logf("lecturas desactualizadas (404 justo tras el 202): %d de %d", stale.Load(), total)
}

// percentiles resume las latencias en p50, p95, p99 y máximo.
func percentiles(d []time.Duration) string {
	if len(d) == 0 {
		return "sin muestras"
	}
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	at := func(q float64) time.Duration { return s[int(float64(len(s)-1)*q)] }
	return fmt.Sprintf("p50=%s p95=%s p99=%s max=%s", at(0.50), at(0.95), at(0.99), s[len(s)-1])
}

func envInt(t *testing.T, name string, def int) int {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		t.Fatalf("%s inválido: %q", name, v)
	}
	return n
}
