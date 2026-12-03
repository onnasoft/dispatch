package cluster

import (
	"bytes"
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
	resp, err := c.client.Get("http://" + c.procs[id].httpAddr + "/v1/status")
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

// post envía un trabajo a un nodo y devuelve el código HTTP.
func (c *cluster3) post(id, jobID string) int {
	c.t.Helper()
	body, _ := json.Marshal(map[string]any{"id": jobID, "max_attempts": 3})
	resp, err := c.client.Post("http://"+c.procs[id].httpAddr+"/v1/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		c.t.Fatalf("POST a %s: %v", id, err)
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

	// Escrituras repartidas entre los tres nodos: los followers las reenvían.
	for i := 0; i < 6; i++ {
		via := c.order[i%3]
		if code := c.post(via, fmt.Sprintf("j-%d", i)); code != http.StatusAccepted {
			t.Fatalf("POST via %s (%s): %d; se esperaba 202", via, c.procs[via].raftAddr, code)
		}
	}
	c.waitConverged(6, 20*time.Second)

	// Lectura local en un follower.
	resp, err := c.client.Get("http://" + c.procs[c.followers(lid)[0]].httpAddr + "/v1/jobs/j-0")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET j-0 en follower: %v %v", resp, err)
	}
	resp.Body.Close()
	resp, err = c.client.Get("http://" + c.procs[lid].httpAddr + "/v1/jobs/no-existe")
	if err != nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET de trabajo inexistente: %v %v", resp, err)
	}
	resp.Body.Close()

	// Caída de un follower: el cluster sigue aceptando escrituras.
	f1 := c.followers(lid)[0]
	c.kill(f1)
	for i := 0; i < 4; i++ {
		if code := c.post(lid, fmt.Sprintf("k-%d", i)); code != http.StatusAccepted {
			t.Fatalf("con un nodo caído, POST = %d; se esperaba 202", code)
		}
	}
	c.waitConverged(10, 20*time.Second)

	// Caída del segundo follower: sin quórum, la escritura responde 503 y no se confirma.
	f2 := c.followers(lid)[0]
	c.kill(f2)
	if code := c.post(lid, "rechazada"); code != http.StatusServiceUnavailable {
		t.Fatalf("sin quórum, POST = %d; se esperaba 503", code)
	}
	s, err := c.status(lid)
	if err != nil || s.Jobs != 10 {
		t.Fatalf("sin quórum, el superviviente tiene %d trabajos (err %v); se esperaban 10", s.Jobs, err)
	}

	// Reinicio de los caídos: recuperan desde disco y se ponen al día.
	c.start(f1)
	c.start(f2)
	c.waitLeader(20 * time.Second)
	// Un reintento puede encontrar el trabajo ya confirmado por el primer intento: 409 también es válido.
	c.eventually(20*time.Second, "escritura aceptada tras recuperar quórum", func() bool {
		code := c.post(c.order[0], "tras-recuperar")
		return code == http.StatusAccepted || code == http.StatusConflict
	})
	// Antes de la caída había 10 trabajos. "tras-recuperar" suma 1 y "rechazada"
	// suma 1 solo si llegó a confirmarse al volver el quórum: son válidos 11 o 12.
	var n int
	c.eventually(20*time.Second, "11 o 12 trabajos en el nodo p1", func() bool {
		s, err := c.status(c.order[0])
		n = s.Jobs
		return err == nil && (n == 11 || n == 12)
	})
	c.waitConverged(n, 20*time.Second)
}

func tailLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
