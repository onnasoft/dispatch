package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/onnasoft/dispatch/internal/pki"
	"github.com/onnasoft/dispatch/internal/storage"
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
	// peers, si no está vacío, sustituye a los peers del cluster en el arranque.
	// Lo usa un nodo nuevo que se une: sus semillas son las del cluster más él mismo.
	peers string
	// Los demás nodos llegan a este proceso por estas direcciones, que son proxies de
	// latencia. El proceso escucha en raftAddr y httpAddr, sus puertos reales.
	advRaft   string
	advHTTP   string
	raftProxy *latencyProxy
	httpProxy *latencyProxy
}

type cluster3 struct {
	t    *testing.T
	root string
	bin  string
	// heartbeat es el -heartbeat de los procesos. El lease del líder es la mitad.
	heartbeat string
	peers     string
	key       string               // keyring de cifrado compartido por los tres nodos
	ca        string               // certificado de la CA del cluster
	certs     map[string][2]string // id -> {certificado, clave} de cada nodo
	procs     map[string]*proceso
	order     []string
	client    *http.Client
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

// allocate reserva puertos nuevos para los tres nodos y fija el mapa de peers.
// Los datos de cada nodo van en dataRoot.
//
// freeAddr no reserva el puerto: cierra el listener y otro proceso puede tomarlo
// antes de que dispatchd lo abra. startAll detecta ese caso y vuelve a llamar aquí.
func (c *cluster3) allocate(dataRoot string) {
	var peers []string
	for _, id := range c.order {
		p := c.procs[id]
		c.bindNode(p)
		p.dir = filepath.Join(dataRoot, id)
		peers = append(peers, fmt.Sprintf("%s=%s@%s", id, p.advRaft, p.advHTTP))
	}
	c.peers = strings.Join(peers, ",")
}

// bindNode reserva los puertos reales del proceso y los proxies de latencia por los
// que se le alcanza. Los demás nodos usan solo las direcciones de los proxies.
func (c *cluster3) bindNode(p *proceso) {
	p.raftAddr = freeAddr(c.t)
	p.httpAddr = freeAddr(c.t)
	p.raftProxy = newLatencyProxy(c.t, p.raftAddr)
	p.httpProxy = newLatencyProxy(c.t, p.httpAddr)
	p.advRaft = p.raftProxy.Addr()
	p.advHTTP = p.httpProxy.Addr()
	if os.Getenv("DISPATCH_NOPROXY") == "1" { // DIAG temporal
		p.advRaft = p.raftAddr
		p.advHTTP = p.httpAddr
	}
}

// latency fija el retraso en todos los canales de los nodos.
func (c *cluster3) latency(d time.Duration) {
	for _, p := range c.procs {
		if p.raftProxy != nil {
			p.raftProxy.setDelay(d)
			p.httpProxy.setDelay(d)
		}
	}
}

// peersOf devuelve el -peers con el que arranca un nodo.
func peersOf(c *cluster3, p *proceso) string {
	if p.peers != "" {
		return p.peers
	}
	return c.peers
}

// startAll arranca los tres nodos. Si alguno no consigue enlazar sus puertos
// (otro proceso se los quedó entre la reserva y el arranque), para todos, reserva
// puertos nuevos con datos limpios y vuelve a intentarlo.
func (c *cluster3) startAll() {
	c.t.Helper()
	const attempts = 5
	for attempt := 1; attempt <= attempts; attempt++ {
		for _, id := range c.order {
			c.start(id)
		}
		if !c.bindFailed(10 * time.Second) {
			return
		}
		c.t.Logf("puertos ocupados en el intento %d: se reservan otros", attempt)
		for _, id := range c.order {
			c.kill(id)
		}
		c.allocate(filepath.Join(c.root, fmt.Sprintf("try-%d", attempt)))
	}
	c.t.Fatal("no se consiguieron puertos libres para el cluster tras varios intentos")
}

// bindFailed espera a que los nodos respondan o a que alguno falle al enlazar.
// Revisa los logs de todos los nodos antes de sondear, y el sondeo tiene un
// timeout corto: un nodo lento no puede ocultar el fallo de otro.
// Devuelve true si alguno falló al enlazar.
func (c *cluster3) bindFailed(plazo time.Duration) bool {
	deadline := time.Now().Add(plazo)
	for time.Now().Before(deadline) {
		for _, id := range c.order {
			b, _ := os.ReadFile(c.procs[id].logPath)
			if strings.Contains(string(b), "address already in use") {
				return true
			}
		}
		ready := 0
		for _, id := range c.order {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+c.procs[id].httpAddr+"/internal/status", nil)
			resp, err := c.client.Do(req)
			if err == nil {
				resp.Body.Close()
				ready++
			}
			cancel()
		}
		if ready == len(c.order) {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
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
		t:         t,
		bin:       buildDispatchd(t),
		heartbeat: "100ms",
		procs:     map[string]*proceso{},
		certs:     map[string][2]string{},
	}
	root := t.TempDir()

	// CA del cluster y keyring compartido, como los produciría el operador.
	ca, err := pki.NewAuthority("atlas-test")
	if err != nil {
		t.Fatal(err)
	}
	if err := ca.WriteCA(root); err != nil {
		t.Fatal(err)
	}
	c.ca = filepath.Join(root, "ca.pem")
	kr, err := storage.NewKeyring()
	if err != nil {
		t.Fatal(err)
	}
	c.key = filepath.Join(root, "keyring.json")
	if err := storage.SaveKeyring(c.key, kr); err != nil {
		t.Fatal(err)
	}
	// Cada nodo tiene su propia copia del keyring, como en un despliegue real.
	keyBytes, err := os.ReadFile(c.key)
	if err != nil {
		t.Fatal(err)
	}
	// Certificado del cliente de prueba: presenta mTLS a la API interna.
	tester, err := ca.Issue("tester", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, err := pki.PeerTLS(tester, ca.Pool())
	if err != nil {
		t.Fatal(err)
	}
	c.client = &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{TLSClientConfig: clientTLS}}
	c.root = root
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("p%d", i)
		nodeCert, err := ca.Issue(id, []net.IP{net.ParseIP("127.0.0.1")}, nil)
		if err != nil {
			t.Fatal(err)
		}
		paths := writeCert(t, root, id, nodeCert)
		c.certs[id] = [2]string{paths.cert, paths.key}
		if err := os.WriteFile(c.keyPath(id), keyBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		c.order = append(c.order, id)
		c.procs[id] = &proceso{id: id}
	}
	c.allocate(filepath.Join(root, "try-0"))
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
		"-id", id, "-data", p.dir, "-raft", p.raftAddr, "-http", p.httpAddr, "-advertise", p.advHTTP,
		"-peers", peersOf(c, p), "-heartbeat", c.heartbeat, "-timeout", "3s",
		"-key-file", c.keyPath(id),
		"-cert", c.certs[id][0], "-cert-key", c.certs[id][1], "-ca", c.ca,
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
	resp, err := c.client.Get("https://" + c.procs[id].httpAddr + "/internal/status")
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
	body := fmt.Sprintf(`{"method":"POST","url":"http://10.0.0.1:9/hook/%d","body":"payload-%d"}`, n, n)
	resp, err := c.client.Post("https://"+c.procs[id].httpAddr+"/api/v1/requests", "application/json", strings.NewReader(body))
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
	resp, err := c.client.Get("https://" + c.procs[id].httpAddr + "/api/v1/requests/" + jobID)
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
	c.startAll()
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

type certPaths struct{ cert, key string }

// writeCert escribe el certificado y la clave de un nodo en root.
func writeCert(t *testing.T, root, id string, c *pki.NodeCert) certPaths {
	t.Helper()
	p := certPaths{cert: filepath.Join(root, id+".pem"), key: filepath.Join(root, id+".key")}
	if err := os.WriteFile(p.cert, c.CertPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.key, c.KeyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// keyPath es el keyring de un nodo.
func (c *cluster3) keyPath(id string) string {
	return filepath.Join(filepath.Dir(c.key), id+"-keyring.json")
}

// TestProcessRecoversLostKeyFromPeer: un nodo que pierde su keyring lo pide a un
// peer por mTLS, arranca y vuelve a tener la misma clave activa.
func TestProcessRecoversLostKeyFromPeer(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de procesos: omitida con -short")
	}
	c := newCluster3(t)
	c.startAll()
	c.waitLeader(20 * time.Second)

	before, err := storage.LoadKeyring(c.keyPath("p3"))
	if err != nil {
		t.Fatal(err)
	}
	c.kill("p3")
	if err := os.Remove(c.keyPath("p3")); err != nil {
		t.Fatal(err)
	}
	c.start("p3")
	c.eventually(25*time.Second, "p3 arranca con el keyring recuperado", func() bool {
		_, err := c.status("p3")
		return err == nil
	})
	after, err := storage.LoadKeyring(c.keyPath("p3"))
	if err != nil {
		t.Fatalf("el keyring recuperado no se guardó: %v", err)
	}
	if after.Active != before.Active {
		t.Fatalf("clave activa tras recuperar: %d; se esperaba %d", after.Active, before.Active)
	}
}

// TestProcessWithoutKeyAndWithoutPeersFails: un nodo sin keyring y sin peers que
// respondan no arranca: falla con error explícito. Nunca genera una clave nueva
// por su cuenta (solo el bootstrap de un cluster vacío lo hace).
func TestProcessWithoutKeyAndWithoutPeersFails(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de procesos: omitida con -short")
	}
	c := newCluster3(t)
	if err := os.Remove(c.keyPath("p2")); err != nil {
		t.Fatal(err)
	}
	c.start("p2")
	p := c.procs["p2"]
	done := make(chan error, 1)
	go func() { done <- p.cmd.Wait() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("un nodo sin clave y sin peers debe terminar con error")
		}
	case <-time.After(30 * time.Second):
		p.cmd.Process.Kill()
		t.Fatal("el nodo sin clave no terminó")
	}
	b, _ := os.ReadFile(p.logPath)
	if !strings.Contains(string(b), "ningún peer") {
		t.Fatalf("el error no explica la falta de clave:\n%s", tailLines(string(b), 20))
	}
	p.cmd = nil
}

// TestStartAllRetriesOnPortCollision: si otro proceso ocupa un puerto entre la
// reserva y el arranque, el cluster reserva puertos nuevos y forma líder igual.
func TestStartAllRetriesOnPortCollision(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba de procesos: omitida con -short")
	}
	c := newCluster3(t)
	taken, err := net.Listen("tcp", c.procs["p2"].httpAddr)
	if err != nil {
		t.Fatal(err)
	}
	c.startAll()
	taken.Close()
	c.waitLeader(20 * time.Second)
}
