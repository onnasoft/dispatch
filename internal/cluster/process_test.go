package cluster

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// proceso es un dispatchd en marcha. Cada uno tiene su directorio de datos y
// sus puertos, que se conservan al reiniciarlo.
type proceso struct {
	id       string
	raftAddr string
	httpAddr string
	dir      string
	logPath  string
	cmd      *exec.Cmd
}

type cluster3 struct {
	t      *testing.T
	bin    string
	peers  string
	procs  map[string]*proceso
	order  []string
	client *http.Client
}

// buildDispatchd compila el binario una vez por prueba.
func buildDispatchd(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "dispatchd")
	out, err := exec.Command("go", "build", "-o", bin, "../../cmd/dispatchd").CombinedOutput()
	if err != nil {
		t.Fatalf("compilar dispatchd: %v\n%s", err, out)
	}
	return bin
}

// freeAddr reserva un puerto libre en localhost.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func newCluster3(t *testing.T) *cluster3 {
	t.Helper()
	c := &cluster3{
		t:      t,
		bin:    buildDispatchd(t),
		procs:  map[string]*proceso{},
		client: &http.Client{Timeout: 15 * time.Second},
	}
	root := t.TempDir()
	var peers []string
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("p%d", i)
		p := &proceso{
			id:       id,
			raftAddr: freeAddr(t),
			httpAddr: freeAddr(t),
			dir:      filepath.Join(root, id),
		}
		c.procs[id] = p
		c.order = append(c.order, id)
		peers = append(peers, fmt.Sprintf("%s=%s@%s", id, p.raftAddr, p.httpAddr))
	}
	c.peers = strings.Join(peers, ",")
	t.Cleanup(func() {
		for _, id := range c.order {
			c.kill(id)
		}
		if t.Failed() {
			for _, id := range c.order {
				b, _ := os.ReadFile(c.procs[id].logPath)
				t.Logf("log de %s (últimas líneas):\n%s", id, tailLines(string(b), 40))
			}
		}
	})
	return c
}

// start lanza el proceso. p1 es el único que hace bootstrap; en reinicios el
// bootstrap se ignora porque ya hay estado en disco.
func (c *cluster3) start(id string) {
	c.t.Helper()
	p := c.procs[id]
	args := []string{
		"-id", id, "-data", p.dir, "-raft", p.raftAddr, "-http", p.httpAddr,
		"-peers", c.peers, "-heartbeat", "100ms", "-timeout", "3s",
	}
	if id == "p1" {
		args = append(args, "-bootstrap")
	}
	logf, err := os.Create(filepath.Join(c.t.TempDir(), id+".log"))
	if err != nil {
		c.t.Fatal(err)
	}
	p.logPath = logf.Name()
	cmd := exec.Command(c.bin, args...)
	cmd.Stdout = logf
	cmd.Stderr = logf
	if err := cmd.Start(); err != nil {
		c.t.Fatalf("arrancar %s: %v", id, err)
	}
	p.cmd = cmd
}

// kill mata el proceso con SIGKILL, sin cierre ordenado.
func (c *cluster3) kill(id string) {
	p := c.procs[id]
	if p == nil || p.cmd == nil {
		return
	}
	p.cmd.Process.Kill()
	p.cmd.Wait()
	p.cmd = nil
}

func (c *cluster3) status(id string) (StatusResponse, error) {
	var s StatusResponse
	resp, err := c.client.Get("http://" + c.procs[id].httpAddr + "/internal/status")
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	err = json.NewDecoder(resp.Body).Decode(&s)
	return s, err
}

// running devuelve los ids de los procesos vivos.
func (c *cluster3) running() []string {
	var out []string
	for _, id := range c.order {
		if c.procs[id].cmd != nil {
			out = append(out, id)
		}
	}
	return out
}

// post encarga una petición en un nodo y devuelve el código y el id devuelto.
func (c *cluster3) post(id string, n int) (int, string) {
	c.t.Helper()
	body := fmt.Sprintf(`{"method":"POST","url":"https://example.com/hook/%d","body":"payload-%d"}`, n, n)
	resp, err := c.client.Post("http://"+c.procs[id].httpAddr+"/api/v1/requests", "application/json", strings.NewReader(body))
	if err != nil {
		c.t.Fatalf("POST a %s: %v", id, err)
	}
	defer resp.Body.Close()
	var r CreateResponse
	json.NewDecoder(resp.Body).Decode(&r)
	return resp.StatusCode, r.ID
}

// getJob consulta un trabajo en un nodo y devuelve su código HTTP.
func (c *cluster3) getJob(id, jobID string) int {
	c.t.Helper()
	resp, err := c.client.Get("http://" + c.procs[id].httpAddr + "/api/v1/requests/" + jobID)
	if err != nil {
		c.t.Fatalf("GET en %s: %v", id, err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

// eventually espera una condición hasta el plazo.
func (c *cluster3) eventually(plazo time.Duration, what string, ok func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(plazo)
	for !ok() {
		if time.Now().After(deadline) {
			c.t.Fatalf("no se cumplió en %v: %s", plazo, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// leaderID devuelve el id del líder según los nodos vivos, o "" si no hay acuerdo.
func (c *cluster3) leaderID() string {
	var lid string
	for _, id := range c.running() {
		s, err := c.status(id)
		if err != nil {
			return ""
		}
		if s.Role == "leader" {
			if lid != "" {
				return ""
			}
			lid = id
		}
	}
	return lid
}

// waitLeader espera un líder único entre los nodos vivos.
func (c *cluster3) waitLeader(plazo time.Duration) string {
	c.t.Helper()
	var lid string
	c.eventually(plazo, "líder único", func() bool {
		lid = c.leaderID()
		return lid != ""
	})
	return lid
}

// waitConverged exige que todos los nodos vivos tengan n trabajos y el mismo digest.
func (c *cluster3) waitConverged(n int, plazo time.Duration) {
	c.t.Helper()
	c.eventually(plazo, fmt.Sprintf("convergencia a %d trabajos", n), func() bool {
		var digest string
		for _, id := range c.running() {
			s, err := c.status(id)
			if err != nil || s.Jobs != n {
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

// followers devuelve los procesos vivos que no son el líder.
func (c *cluster3) followers(lid string) []string {
	var out []string
	for _, id := range c.running() {
		if id != lid {
			out = append(out, id)
		}
	}
	return out
}

func TestProcessesFormClusterForwardAndSurviveCrashes(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de procesos: omitida con -short")
	}
	c := newCluster3(t)
	for _, id := range c.order {
		c.start(id)
	}
	lid := c.waitLeader(20 * time.Second)

	// Escrituras repartidas entre los tres nodos: los followers reenvían.
	n := 0
	for i := 0; i < 6; i++ {
		via := c.order[i%3]
		code, _ := c.post(via, n)
		n++
		if code != http.StatusAccepted {
			t.Fatalf("POST vía %s: %d; se esperaba 202", via, code)
		}
	}
	c.waitConverged(6, 20*time.Second)

	// Consulta en un follower y trabajo inexistente.
	f1 := c.followers(lid)[0]
	code, firstID := c.post(f1, n)
	n++
	if code != http.StatusAccepted {
		t.Fatalf("POST para el trabajo de consulta: %d", code)
	}
	c.waitConverged(7, 20*time.Second)
	if got := c.getJob(f1, firstID); got != http.StatusOK {
		t.Fatalf("GET del trabajo en follower = %d; se esperaba 200", got)
	}
	if got := c.getJob(lid, "no-existe"); got != http.StatusNotFound {
		t.Fatalf("GET de trabajo inexistente = %d; se esperaba 404", got)
	}

	// Caída de un follower: el cluster sigue aceptando escrituras.
	c.kill(f1)
	for i := 0; i < 4; i++ {
		if code, _ := c.post(lid, n); code != http.StatusAccepted {
			t.Fatalf("con un nodo caído, POST = %d; se esperaba 202", code)
		}
		n++
	}
	c.waitConverged(11, 20*time.Second)

	// Reinicio del follower caído: se pone al día desde disco y desde el líder.
	c.start(f1)
	c.waitConverged(11, 20*time.Second)

	// Un 202 debe sobrevivir a la caída del nodo que lo recibió: el payload y el
	// trabajo están en una mayoría antes de responder.
	code, survivorID := c.post(lid, n)
	n++
	if code != http.StatusAccepted {
		t.Fatalf("POST antes de la caída del líder: %d", code)
	}
	c.waitConverged(12, 20*time.Second)
	c.kill(lid)
	newLeader := c.waitLeader(20 * time.Second)
	if newLeader == lid {
		t.Fatalf("el líder caído sigue apareciendo como líder")
	}
	for _, id := range c.running() {
		if got := c.getJob(id, survivorID); got != http.StatusOK {
			t.Fatalf("tras caer el receptor, el trabajo no está en %s (código %d)", id, got)
		}
	}

	// Sin quórum (dos caídos de tres): 503 y el superviviente no cambia su estado.
	other := c.followers(newLeader)[0]
	c.kill(other)
	if code, _ := c.post(c.running()[0], n); code != http.StatusServiceUnavailable {
		t.Fatalf("sin quórum, POST = %d; se esperaba 503", code)
	}
	s, err := c.status(c.running()[0])
	if err != nil || s.Jobs != 12 {
		t.Fatalf("sin quórum, el superviviente tiene %d trabajos (err %v); se esperaban 12", s.Jobs, err)
	}

	// Recuperación completa: los caídos vuelven desde disco y el cluster acepta de nuevo.
	c.start(lid)
	c.start(other)
	c.waitLeader(20 * time.Second)
	c.eventually(20*time.Second, "escritura aceptada tras recuperar quórum", func() bool {
		code, _ := c.post(c.order[0], n)
		return code == http.StatusAccepted
	})
	c.waitConverged(13, 20*time.Second)
	for _, id := range c.order {
		if got := c.getJob(id, survivorID); got != http.StatusOK {
			t.Fatalf("tras la recuperación, %s no tiene el trabajo sobreviviente (%d)", id, got)
		}
	}
}

// tailLines devuelve las últimas n líneas de s, para volcar logs al fallar.
func tailLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
