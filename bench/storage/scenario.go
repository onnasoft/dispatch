package main

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Escenario: N trabajos de ~1 KB de metadatos, sin payloads HTTP.
//
// Por trabajo se ejecuta el ciclo completo:
//   crear      2 mutaciones (job + índice de pendientes)
//   reclamar   1 lectura + 3 mutaciones (quitar de pendientes, job, índice de activos)
//   renovar    1 mutación (lease)
//   finalizar  3 mutaciones (job, intento, quitar de activos)
//   consultar estado x2 y consultar resultado x1 cada 5 trabajos
//
// Además, una fase de recuperación: reabrir la base con los N trabajos pendientes y
// recorrer el índice de pendientes leyendo cada trabajo.
//
// Todas las operaciones lógicas son atómicas (una transacción/batch) y confirman con fsync.

const (
	stPending    byte = 1
	stProcessing byte = 2
	stCompleted  byte = 3
	resultCode        = 200
	leaseFirst        = 30 * time.Second
	leaseRenew        = 60 * time.Second
	attemptSize       = 64
)

type scenarioCfg struct {
	engine, dir string
	jobs, conc  int
	batch       int
	metaSize    int
	seed        uint64
}

// ---- claves: prefijo de un byte + ID en big-endian (orden de creación) ----

func be(id uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, id)
	return b
}

func jobKey(id uint64) []byte  { return append([]byte("j"), be(id)...) }
func pendKey(id uint64) []byte { return append([]byte("p"), be(id)...) }
func actKey(id uint64) []byte  { return append([]byte("a"), be(id)...) }
func attKey(id uint64) []byte  { return append([]byte("t"), be(id)...) }

// jobRecord: metadatos de tamaño fijo.
// Layout: [0] estado, [1:9] generación, [9:17] expiración (ns), [17:25] id,
// [25:27] código HTTP del resultado; el resto es relleno determinista.
func jobRecord(id uint64, st byte, gen uint64, expiry int64, code uint16, size int) []byte {
	v := make([]byte, size)
	v[0] = st
	binary.BigEndian.PutUint64(v[1:], gen)
	binary.BigEndian.PutUint64(v[9:], uint64(expiry))
	binary.BigEndian.PutUint64(v[17:], id)
	binary.BigEndian.PutUint16(v[25:], code)
	for j := 27; j < size; j++ {
		if incompressible {
			v[j] = byte(mix(id*uint64(size) + uint64(j)))
		} else {
			v[j] = byte(j*31 + int(id))
		}
	}
	return v
}

// incompressible: con -random, el relleno es pseudoaleatorio (difícil de comprimir),
// para no favorecer a motores con compresión. Sin el flag, el patrón es muy repetitivo.
var incompressible bool

// mix es splitmix64: determinista y sin correlación visible entre entradas consecutivas.
func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func attemptRecord(id uint64) []byte {
	v := make([]byte, attemptSize)
	binary.BigEndian.PutUint64(v, id)
	return v
}

var indexVal = []byte{1}

// ---- escritura: directa o agrupada ----

type writer interface {
	write(ops []op) error
}

type directWriter struct{ st store }

func (w directWriter) write(ops []op) error { return w.st.Apply(ops) }

// committer agrupa las operaciones lógicas de los workers en un único Apply
// (un commit con fsync). Toma hasta max solicitudes de las que estén en cola;
// no espera a llenar el lote, así que con poca concurrencia los lotes son pequeños.
type committer struct {
	st     store
	max    int
	in     chan creq
	done   chan struct{}
	nBatch atomic.Int64
	nOps   atomic.Int64
}

type creq struct {
	ops   []op
	reply chan error
}

func newCommitter(st store, max int) *committer {
	c := &committer{st: st, max: max, in: make(chan creq, 4096), done: make(chan struct{})}
	go c.run()
	return c
}

func (c *committer) run() {
	defer close(c.done)
	for first := range c.in {
		batch := []creq{first}
	fill:
		for len(batch) < c.max {
			select {
			case r, ok := <-c.in:
				if !ok {
					break fill
				}
				batch = append(batch, r)
			default:
				break fill
			}
		}
		var ops []op
		for _, r := range batch {
			ops = append(ops, r.ops...)
		}
		err := c.st.Apply(ops)
		c.nBatch.Add(1)
		c.nOps.Add(int64(len(batch)))
		for _, r := range batch {
			r.reply <- err
		}
	}
}

func (c *committer) write(ops []op) error {
	reply := make(chan error, 1)
	c.in <- creq{ops: ops, reply: reply}
	return <-reply
}

func (c *committer) stop() {
	close(c.in)
	<-c.done
}

// ---- medición ----

type cpuTimes struct{ user, sys time.Duration }

func tv(t syscall.Timeval) time.Duration {
	return time.Duration(t.Sec)*time.Second + time.Duration(t.Usec)*time.Microsecond
}

func cpuNow() cpuTimes {
	var ru syscall.Rusage
	must(syscall.Getrusage(syscall.RUSAGE_SELF, &ru), "getrusage")
	return cpuTimes{tv(ru.Utime), tv(ru.Stime)}
}

func maxRSSMB() float64 {
	var ru syscall.Rusage
	must(syscall.Getrusage(syscall.RUSAGE_SELF, &ru), "getrusage")
	return float64(ru.Maxrss) / 1024
}

// ioCounters: contadores del propio proceso (/proc/self/io). Incluyen las escrituras
// de Pebble en segundo plano (compactación) porque son del mismo proceso.
type ioCounters struct{ syscr, syscw, writeBytes uint64 }

func ioNow() ioCounters {
	data, err := os.ReadFile("/proc/self/io")
	must(err, "leer /proc/self/io")
	var c ioCounters
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) != 2 {
			continue
		}
		v, _ := strconv.ParseUint(f[1], 10, 64)
		switch f[0] {
		case "syscr:":
			c.syscr = v
		case "syscw:":
			c.syscw = v
		case "write_bytes:":
			c.writeBytes = v
		}
	}
	return c
}

type meter struct {
	name string
	t0   time.Time
	c0   cpuTimes
	io0  ioCounters
}

type phaseResult struct {
	name     string
	ops      int
	wall     time.Duration
	cpu      time.Duration
	iops     float64 // llamadas read+write del proceso por segundo
	writeMBs float64 // bytes enviados al almacenamiento por segundo
}

func startMeter(name string) meter {
	return meter{name: name, t0: time.Now(), c0: cpuNow(), io0: ioNow()}
}

func (m meter) stop(ops int) phaseResult {
	wall := time.Since(m.t0)
	c := cpuNow()
	d := ioNow()
	cpu := (c.user - m.c0.user) + (c.sys - m.c0.sys)
	io := float64((d.syscr - m.io0.syscr) + (d.syscw - m.io0.syscw))
	mb := float64(d.writeBytes-m.io0.writeBytes) / 1e6
	return phaseResult{
		name:     m.name,
		ops:      ops,
		wall:     wall,
		cpu:      cpu,
		iops:     io / wall.Seconds(),
		writeMBs: mb / wall.Seconds(),
	}
}

type latencies map[string][]time.Duration

func (l latencies) add(name string, t time.Time) {
	l[name] = append(l[name], time.Since(t))
}

// runWorkers reparte los índices 0..n-1 entre conc workers. Cada worker tiene su
// propio generador y sus propias latencias; se combinan al final.
func runWorkers(conc int, n uint64, seed uint64, errs *atomic.Int64,
	fn func(i uint64, rng *rand.Rand, l latencies) error) latencies {
	var next atomic.Uint64
	var mu sync.Mutex
	merged := latencies{}
	var wg sync.WaitGroup
	for c := 0; c < conc; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(c)+1))
			local := latencies{}
			for {
				i := next.Add(1) - 1
				if i >= n {
					break
				}
				if err := fn(i, rng, local); err != nil {
					errs.Add(1)
				}
			}
			mu.Lock()
			for k, v := range local {
				merged[k] = append(merged[k], v...)
			}
			mu.Unlock()
		}(c)
	}
	wg.Wait()
	return merged
}

// ---- disco: muestreo del tamaño máximo ----

type sampler struct {
	dir  string
	peak atomic.Int64
	stop chan struct{}
	done chan struct{}
}

func startSampler(dir string) *sampler {
	s := &sampler{dir: dir, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		t := time.NewTicker(250 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-t.C:
				if v := dirSize(dir); v > s.peak.Load() {
					s.peak.Store(v)
				}
			}
		}
	}()
	return s
}

func (s *sampler) finish() int64 {
	close(s.stop)
	<-s.done
	if v := dirSize(s.dir); v > s.peak.Load() {
		s.peak.Store(v)
	}
	return s.peak.Load()
}

// ---- resumen de latencias ----

func printLatency(l latencies, name string) {
	d := l[name]
	if len(d) == 0 {
		return
	}
	sort.Slice(d, func(a, b int) bool { return d[a] < d[b] })
	fmt.Printf("lat=%-9s n=%-7d p50_ms=%s p95_ms=%s p99_ms=%s max_ms=%s\n",
		name, len(d), ms(percentile(d, 0.50)), ms(percentile(d, 0.95)),
		ms(percentile(d, 0.99)), ms(d[len(d)-1]))
}

func printPhase(p phaseResult) {
	fmt.Printf("fase=%-10s ops=%-7d wall_s=%-8.2f ops_s=%-9.0f cpu_cores=%-5.2f iops=%-9.0f write_MBs=%.1f\n",
		p.name, p.ops, p.wall.Seconds(), float64(p.ops)/p.wall.Seconds(),
		p.cpu.Seconds()/p.wall.Seconds(), p.iops, p.writeMBs)
}

// ---- escenario ----

func runScenario(cfg scenarioCfg) {
	N := uint64(cfg.jobs)
	size := cfg.metaSize
	must(os.RemoveAll(cfg.dir), "limpiar")

	st, err := openStore(cfg.engine, cfg.dir)
	must(err, "abrir")
	var cm *committer
	var w writer = directWriter{st}
	if cfg.batch > 1 {
		cm = newCommitter(st, cfg.batch)
		w = cm
	}

	smp := startSampler(cfg.dir)
	var errs atomic.Int64
	var failures []string
	var integrity = true

	// Fase 1: crear N trabajos (pendientes).
	mCreate := startMeter("crear")
	createLat := runWorkers(cfg.conc, N, cfg.seed, &errs, func(id uint64, _ *rand.Rand, l latencies) error {
		t := time.Now()
		err := w.write([]op{
			{key: jobKey(id), val: jobRecord(id, stPending, 0, 0, 0, size)},
			{key: pendKey(id), val: indexVal},
		})
		l.add("crear", t)
		return err
	})
	pCreate := mCreate.stop(int(N))

	// Fase 2: recuperación. Cerrar, reabrir y recorrer el índice de pendientes.
	if cm != nil {
		cm.stop()
		cm = nil
	}
	must(st.Close(), "cerrar tras crear")
	t := time.Now()
	st, err = openStore(cfg.engine, cfg.dir)
	must(err, "reabrir con pendientes")
	reopenPending := time.Since(t)

	mScan := startMeter("recuperar")
	var pendingIDs []uint64
	must(st.Scan([]byte("p"), func(k, _ []byte) error {
		pendingIDs = append(pendingIDs, binary.BigEndian.Uint64(k[1:9]))
		return nil
	}), "recorrer pendientes")
	verified := 0
	for _, id := range pendingIDs {
		v, ok, err := st.Get(jobKey(id))
		if err == nil && ok && v[0] == stPending {
			verified++
		}
	}
	pScan := mScan.stop(len(pendingIDs))
	if uint64(len(pendingIDs)) != N || uint64(verified) != N {
		integrity = false
		failures = append(failures, fmt.Sprintf("recuperación: índice=%d verificados=%d esperados=%d", len(pendingIDs), verified, N))
	}

	// Fase 3: ciclo de trabajo con workers concurrentes y consultas intercaladas.
	if cfg.batch > 1 {
		cm = newCommitter(st, cfg.batch)
		w = cm
	} else {
		w = directWriter{st}
	}
	var mismatches atomic.Int64
	mWork := startMeter("ciclo")
	workLat := runWorkers(cfg.conc, N, cfg.seed+1, &errs, func(id uint64, rng *rand.Rand, l latencies) error {
		// reclamar: lectura + 3 mutaciones
		t := time.Now()
		v, ok, err := st.Get(jobKey(id))
		if err != nil {
			return err
		}
		if !ok || v[0] != stPending {
			mismatches.Add(1)
		}
		now := time.Now().UnixNano()
		err = w.write([]op{
			{key: pendKey(id), del: true},
			{key: jobKey(id), val: jobRecord(id, stProcessing, 1, now+int64(leaseFirst), 0, size)},
			{key: actKey(id), val: indexVal},
		})
		l.add("reclamar", t)
		if err != nil {
			return err
		}

		// renovar: 1 mutación (lease)
		t = time.Now()
		err = w.write([]op{
			{key: jobKey(id), val: jobRecord(id, stProcessing, 1, time.Now().UnixNano()+int64(leaseRenew), 0, size)},
		})
		l.add("renovar", t)
		if err != nil {
			return err
		}

		// finalizar: 3 mutaciones
		t = time.Now()
		err = w.write([]op{
			{key: jobKey(id), val: jobRecord(id, stCompleted, 1, 0, resultCode, size)},
			{key: attKey(id), val: attemptRecord(id)},
			{key: actKey(id), del: true},
		})
		l.add("finalizar", t)
		if err != nil {
			return err
		}

		// consultar estado x2 sobre trabajos aleatorios
		for q := 0; q < 2; q++ {
			rid := rng.Uint64N(N)
			t = time.Now()
			_, _, err := st.Get(jobKey(rid))
			l.add("estado", t)
			if err != nil {
				return err
			}
		}
		// consultar resultado x1 cada 5 trabajos
		if id%5 == 0 {
			t = time.Now()
			v, ok, err := st.Get(jobKey(id))
			l.add("resultado", t)
			if err != nil {
				return err
			}
			if !ok || v[0] != stCompleted {
				mismatches.Add(1)
			}
		}
		return nil
	})
	pWork := mWork.stop(int(N) * 4)
	if mismatches.Load() > 0 {
		integrity = false
		failures = append(failures, fmt.Sprintf("%d lecturas de estado inesperado", mismatches.Load()))
	}

	var committedBatches, committedOps int64
	if cm != nil {
		committedBatches = cm.nBatch.Load()
		committedOps = cm.nOps.Load()
		cm.stop()
		cm = nil
	}

	// Verificación final: sin activos ni pendientes, N intentos y N trabajos completados.
	countPrefix := func(prefix string, pred func(v []byte) bool) int {
		c := 0
		must(st.Scan([]byte(prefix), func(_, v []byte) error {
			if pred == nil || pred(v) {
				c++
			}
			return nil
		}), "verificación "+prefix)
		return c
	}
	pend := countPrefix("p", nil)
	act := countPrefix("a", nil)
	att := countPrefix("t", nil)
	completed := countPrefix("j", func(v []byte) bool { return v[0] == stCompleted })
	if pend != 0 || act != 0 || att != int(N) || completed != int(N) {
		integrity = false
		failures = append(failures, fmt.Sprintf("final: pendientes=%d activos=%d intentos=%d completados=%d", pend, act, att, completed))
	}

	extras := st.Extra()
	must(st.Close(), "cerrar final")
	peakDisk := smp.finish()
	finalDisk := dirSize(cfg.dir)

	// Recuperación final: reabrir con N trabajos completados.
	t = time.Now()
	st, err = openStore(cfg.engine, cfg.dir)
	must(err, "reabrir final")
	reopenFinal := time.Since(t)
	st.Close()

	// ---- salida ----
	fmt.Printf("== escenario engine=%s modo=%s conc=%d trabajos=%d meta_bytes=%d\n",
		cfg.engine, batchLabel(cfg.batch), cfg.conc, N, size)
	printPhase(pCreate)
	printPhase(pScan)
	printPhase(pWork)
	fmt.Printf("durabilidad=fsync_por_commit mutaciones_escritura=%d lecturas_estructura=%d\n",
		int(N)*9, int(N)+int(N)*2+int(N)/5+int(N))
	for _, name := range []string{"crear", "reclamar", "renovar", "finalizar", "estado", "resultado"} {
		printLatency(createLat, name)
		printLatency(workLat, name)
	}
	fmt.Printf("throughput_jobs_per_s=%.0f (crear+ciclo, sin recuperación)\n",
		float64(N)/(pCreate.wall+pWork.wall).Seconds())
	fmt.Printf("recuperacion_reabrir_con_pendientes_ms=%s recuperacion_recorrido_ms=%s recuperacion_trabajos_per_s=%.0f\n",
		ms(reopenPending), ms(pScan.wall), float64(len(pendingIDs))/pScan.wall.Seconds())
	fmt.Printf("reabrir_final_ms=%s\n", ms(reopenFinal))
	fmt.Printf("disco_final_bytes=%d disco_pico_bytes=%d disco_bytes_por_trabajo=%.0f\n",
		finalDisk, peakDisk, float64(finalDisk)/float64(N))
	fmt.Printf("ram_max_rss_mb=%.1f\n", maxRSSMB())
	if committedBatches > 0 {
		fmt.Printf("batch_commits=%d batch_ops=%d batch_promedio=%.1f\n",
			committedBatches, committedOps, float64(committedOps)/float64(committedBatches))
	}
	keys := make([]string, 0, len(extras))
	for k := range extras {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("%s=%s\n", k, extras[k])
	}
	if integrity && errs.Load() == 0 {
		fmt.Println("integridad=ok")
	} else {
		fmt.Printf("integridad=FALLO errores_operacion=%d\n", errs.Load())
		for _, f := range failures {
			fmt.Println("  -", f)
		}
		os.Exit(1)
	}
}

func batchLabel(b int) string {
	if b <= 1 {
		return "individual"
	}
	return fmt.Sprintf("batch%d", b)
}
