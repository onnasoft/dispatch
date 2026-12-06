package cluster

import (
	"net/http"
	"sort"
	"testing"
	"time"
)

// waitSameState espera a que los nodos vivos tengan el mismo estado y al menos n
// trabajos. Un timeout de escritura no es un fallo: la entrada puede confirmarse
// después, así que el número final puede superar a los trabajos confirmados.
func (c *cluster3) waitSameState(n int, plazo time.Duration) {
	c.t.Helper()
	c.eventually(plazo, "estado idéntico en los nodos vivos", func() bool {
		var digest string
		for _, id := range c.running() {
			s, err := c.status(id)
			if err != nil || s.Jobs < n {
				return false
			}
			if digest == "" {
				digest = s.Digest
			} else if s.Digest != digest {
				return false
			}
		}
		return digest != ""
	})
}

// TestProcessesSurviveDoubleCrash: dos procesos caen a la vez con SIGKILL. El
// superviviente no tiene quórum y sus escrituras no se confirman. Al reiniciar los
// dos, vuelve el quórum; lo confirmado antes sigue ahí y los nodos convergen.
func TestProcessesSurviveDoubleCrash(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de procesos: omitida con -short")
	}
	c := newCluster3(t)
	c.startAll()
	c.waitLeader(20 * time.Second)

	var confirmed []string
	for i := 0; i < 5; i++ {
		code, id := c.post(c.order[i%3], i)
		if code != http.StatusAccepted {
			t.Fatalf("POST previo: %d", code)
		}
		confirmed = append(confirmed, id)
	}
	c.waitSameState(len(confirmed), 20*time.Second)

	// Caen p2 y p3 a la vez. Solo queda p1.
	c.kill("p2")
	c.kill("p3")
	if code, _ := c.post("p1", 100); code == http.StatusAccepted {
		t.Fatal("un nodo solo confirmó una escritura sin quórum")
	}

	// Vuelven los dos: se recupera el quórum.
	c.start("p2")
	c.start("p3")
	c.waitLeader(20 * time.Second)
	for i := 0; i < 3; i++ {
		code, id := c.post(c.order[i%3], 200+i)
		if code != http.StatusAccepted {
			t.Fatalf("POST tras la recuperación: %d", code)
		}
		confirmed = append(confirmed, id)
	}
	c.waitSameState(len(confirmed), 30*time.Second)

	for _, id := range c.running() {
		for _, jobID := range confirmed {
			if got := c.getJob(id, jobID); got != http.StatusOK {
				t.Fatalf("trabajo confirmado %s: %d en %s", jobID, got, id)
			}
		}
	}
}

// TestProcessesWorkUnderLatency: cada mensaje entre nodos llega con 30 ms de retraso.
// El cluster debe seguir confirmando sin fallos, y cada escritura tarda al menos un
// viaje de ida y vuelta, lo que demuestra que el retraso se aplica de verdad.
func TestProcessesWorkUnderLatency(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de procesos: omitida con -short")
	}
	c := newCluster3(t)
	// Heartbeat de producción: el lease del líder es heartbeat/2 y debe tolerar el RTT.
	c.heartbeat = "1s"
	c.startAll()
	c.waitLeader(20 * time.Second)
	c.latency(30 * time.Millisecond)

	var confirmed []string
	var took []time.Duration
	for i := 0; i < 20; i++ {
		t0 := time.Now()
		code, id := c.post(c.order[i%3], i)
		took = append(took, time.Since(t0))
		if code != http.StatusAccepted {
			t.Fatalf("POST con latencia: %d", code)
		}
		confirmed = append(confirmed, id)
	}
	c.waitSameState(len(confirmed), 30*time.Second)
	for _, id := range c.running() {
		for _, jobID := range confirmed {
			if got := c.getJob(id, jobID); got != http.StatusOK {
				t.Fatalf("trabajo %s: %d en %s", jobID, got, id)
			}
		}
	}

	sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
	median := took[len(took)/2]
	if median < 60*time.Millisecond {
		t.Fatalf("mediana de escritura %s: la latencia inyectada (30 ms por sentido) no se aprecia", median)
	}
	t.Logf("latencia inyectada 30 ms por sentido: mediana de POST %s, máximo %s", median, took[len(took)-1])
}
