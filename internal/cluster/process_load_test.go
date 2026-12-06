package cluster

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestLoadProcesses mide la API con tres procesos dispatchd reales: transporte raft
// TCP entre procesos y HTTPS, cada uno con su puerto. Solo corre con DISPATCH_LOAD=1.
// DISPATCH_LOAD_N y DISPATCH_LOAD_C fijan peticiones y concurrencia.
//
// Sigue siendo un solo equipo: la red es loopback, sin latencia real. Las cifras
// no sustituyen la medición en tres máquinas (sección 17).
func TestLoadProcesses(t *testing.T) {
	if os.Getenv("DISPATCH_LOAD") != "1" {
		t.Skip("prueba de carga: DISPATCH_LOAD=1 para ejecutarla")
	}
	total := envInt(t, "DISPATCH_LOAD_N", 2000)
	conc := envInt(t, "DISPATCH_LOAD_C", 16)

	c := newCluster3(t)
	c.startAll()
	c.waitLeader(20 * time.Second)

	var (
		mu     sync.Mutex
		posts  []time.Duration
		gets   []time.Duration
		failed atomic.Int64
		stale  atomic.Int64
		next   atomic.Int64
		sample atomic.Value
		wg     sync.WaitGroup
	)
	ids := c.order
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
				body := fmt.Sprintf(`{"method":"POST","url":"http://10.0.0.1:9/hook/%d","body":"payload-%d"}`, i, i)
				t0 := time.Now()
				resp, err := c.client.Post("https://"+c.procs[via].httpAddr+"/api/v1/requests", "application/json", strings.NewReader(body))
				d := time.Since(t0)
				if err != nil {
					failed.Add(1)
					sample.Store(err.Error())
					continue
				}
				var cr CreateResponse
				json.NewDecoder(resp.Body).Decode(&cr)
				resp.Body.Close()
				if resp.StatusCode != http.StatusAccepted {
					failed.Add(1)
					sample.Store(fmt.Sprintf("POST %d", resp.StatusCode))
					continue
				}
				// Consulta en otro nodo, sin cabecera de token: puede llegar antes de aplicar.
				other := ids[rng.Intn(len(ids))]
				t1 := time.Now()
				g, err := c.client.Get("https://" + c.procs[other].httpAddr + "/api/v1/requests/" + cr.ID)
				gd := time.Since(t1)
				if err != nil {
					failed.Add(1)
					sample.Store(err.Error())
					continue
				}
				g.Body.Close()
				switch g.StatusCode {
				case http.StatusOK:
				case http.StatusNotFound:
					stale.Add(1)
				default:
					failed.Add(1)
					sample.Store(fmt.Sprintf("GET %d", g.StatusCode))
				}
				mu.Lock()
				posts = append(posts, d)
				gets = append(gets, gd)
				mu.Unlock()
			}
		}(int64(w) + 1)
	}
	wg.Wait()
	elapsed := time.Since(start)

	if n := failed.Load(); n > 0 {
		s, _ := sample.Load().(string)
		t.Fatalf("%d peticiones fallaron de %d; ejemplo: %s", n, total, s)
	}
	c.waitSameState(total, 60*time.Second)
	t.Logf("procesos reales, loopback TCP+HTTPS: peticiones %d, concurrencia %d, duración %s, %.0f POST/s",
		total, conc, elapsed.Round(time.Millisecond), float64(total)/elapsed.Seconds())
	t.Logf("POST (202): %s", percentiles(posts))
	t.Logf("GET en otro nodo: %s", percentiles(gets))
	t.Logf("consultas 404 justo tras el 202, sin cabecera: %d de %d", stale.Load(), total)
}
