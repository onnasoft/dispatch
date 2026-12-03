// Prueba comparativa de almacenamiento embebido para el estado de Dispatch.
//
// Modos:
//
//	scenario  Escenario de 100 000 trabajos con workers concurrentes (ver scenario.go).
//	bench     Escrituras durables secuenciales, lecturas aleatorias y tamaño en disco.
//	crash     Corte con SIGKILL en instantes aleatorios y comprobación de recuperación.
//	writer    Uso interno de crash.
package main

import (
	"bytes"
	"encoding/binary"
	"flag"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Durabilidad: todas las escrituras confirman con fsync. Ambos motores la cumplen
// en Apply, así que no hay modo asíncrono que comparar.

func key(i uint64) []byte { return []byte(fmt.Sprintf("%016d", i)) }

// value genera un contenido determinista de tamaño fijo que empieza por i.
func value(i uint64, size int) []byte {
	v := make([]byte, size)
	binary.BigEndian.PutUint64(v, i)
	for j := 8; j < size; j++ {
		v[j] = byte('a' + (j+int(i))%26)
	}
	return v
}

func dirSize(dir string) int64 {
	var total int64
	filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return total
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(float64(len(sorted)-1)*p)]
}

func ms(d time.Duration) string { return fmt.Sprintf("%.3f", float64(d.Microseconds())/1000) }

func must(err error, what string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "error en %s: %v\n", what, err)
		os.Exit(1)
	}
}

// ---- bench ----

func runBench(engine, dir string, n, reads, size int) {
	must(os.RemoveAll(dir), "limpiar")
	st, err := openStore(engine, dir)
	must(err, "abrir")

	lat := make([]time.Duration, 0, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		t := time.Now()
		must(st.Apply([]op{{key: key(uint64(i)), val: value(uint64(i), size)}}), "apply")
		lat = append(lat, time.Since(t))
	}
	writeTotal := time.Since(start)
	must(st.Close(), "cerrar")
	sizeOnDisk := dirSize(dir)

	t := time.Now()
	st, err = openStore(engine, dir)
	must(err, "reabrir")
	reopen := time.Since(t)

	r := rand.New(rand.NewPCG(42, 7))
	rlat := make([]time.Duration, 0, reads)
	bad := 0
	start = time.Now()
	for j := 0; j < reads; j++ {
		i := r.Uint64N(uint64(n))
		t := time.Now()
		v, ok, err := st.Get(key(i))
		rlat = append(rlat, time.Since(t))
		must(err, "get")
		if !ok || !bytes.Equal(v, value(i, size)) {
			bad++
		}
	}
	readTotal := time.Since(start)
	must(st.Close(), "cerrar")

	sort.Slice(lat, func(a, b int) bool { return lat[a] < lat[b] })
	sort.Slice(rlat, func(a, b int) bool { return rlat[a] < rlat[b] })

	fmt.Printf("engine=%s writes=%d value_bytes=%d\n", engine, n, size)
	fmt.Printf("write_ops_per_s=%.0f\n", float64(n)/writeTotal.Seconds())
	fmt.Printf("write_p50_ms=%s write_p99_ms=%s write_max_ms=%s\n",
		ms(percentile(lat, 0.50)), ms(percentile(lat, 0.99)), ms(lat[len(lat)-1]))
	fmt.Printf("disk_bytes=%d disk_per_record=%.0f\n", sizeOnDisk, float64(sizeOnDisk)/float64(n))
	fmt.Printf("reopen_ms=%s\n", ms(reopen))
	fmt.Printf("reads=%d read_ops_per_s=%.0f read_p50_ms=%s read_p99_ms=%s read_bad=%d\n",
		reads, float64(reads)/readTotal.Seconds(),
		ms(percentile(rlat, 0.50)), ms(percentile(rlat, 0.99)), bad)
}

// ---- writer y crash ----

func runWriter(engine, dir string, size int) {
	st, err := openStore(engine, dir)
	must(err, "abrir writer")
	for i := uint64(0); ; i++ {
		must(st.Apply([]op{{key: key(i), val: value(i, size)}}), "apply writer")
		// Solo se imprime después de que Apply haya devuelto: es un compromiso confirmado.
		fmt.Printf("ack %d\n", i)
	}
}

func runCrash(engine, dir string, rounds, size int, seed uint64) {
	self, err := os.Executable()
	must(err, "ejecutable")
	r := rand.New(rand.NewPCG(seed, 99))

	var failures, totalAcked, totalExtra int
	var reopenSum time.Duration

	for round := 1; round <= rounds; round++ {
		must(os.RemoveAll(dir), "limpiar")

		var buf bytes.Buffer
		cmd := exec.Command(self, "writer", "-engine", engine, "-dir", dir, "-size", strconv.Itoa(size))
		cmd.Stdout = &buf
		must(cmd.Start(), "lanzar writer")

		time.Sleep(time.Duration(300+r.IntN(1200)) * time.Millisecond)
		must(cmd.Process.Kill(), "matar writer")
		cmd.Wait() // error esperado: "signal: killed"

		// Solo cuentan las líneas completas: la última puede haberse cortado a medias.
		last := int64(-1)
		for _, line := range strings.Split(buf.String(), "\n") {
			if !strings.HasPrefix(line, "ack ") {
				continue
			}
			if n, err := strconv.ParseInt(strings.TrimPrefix(line, "ack "), 10, 64); err == nil && n > last {
				last = n
			}
		}

		t := time.Now()
		st, err := openStore(engine, dir)
		reopen := time.Since(t)
		reopenSum += reopen
		if err != nil {
			failures++
			fmt.Printf("round=%d FAIL reapertura: %v\n", round, err)
			continue
		}

		missing, corrupt := 0, 0
		for i := int64(0); i <= last; i++ {
			v, ok, err := st.Get(key(uint64(i)))
			switch {
			case err != nil || !ok:
				missing++
			case !bytes.Equal(v, value(uint64(i), size)):
				corrupt++
			}
		}
		// Escrituras confirmadas en el disco pero no impresas antes del corte: permitidas.
		extra := 0
		for i := last + 1; ; i++ {
			if _, ok, _ := st.Get(key(uint64(i))); !ok {
				break
			}
			extra++
		}
		st.Close()

		status := "ok"
		if missing > 0 || corrupt > 0 {
			failures++
			status = "FAIL"
		}
		totalAcked += int(last + 1)
		totalExtra += extra
		fmt.Printf("round=%d acked=%d lost=%d corrupt=%d committed_unacked=%d reopen_ms=%s result=%s\n",
			round, last+1, missing, corrupt, extra, ms(reopen), status)
	}

	fmt.Printf("summary engine=%s rounds=%d failures=%d acked_total=%d committed_unacked_total=%d mean_reopen_ms=%s\n",
		engine, rounds, failures, totalAcked, totalExtra, ms(reopenSum/time.Duration(rounds)))
	if failures > 0 {
		os.Exit(1)
	}
}

// ---- dispatch ----

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "uso: storagebench scenario|bench|crash|writer [flags]")
		os.Exit(2)
	}
	mode := os.Args[1]
	fl := flag.NewFlagSet(mode, flag.ExitOnError)
	engine := fl.String("engine", "bolt", "bolt | pebble")
	dir := fl.String("dir", "", "directorio de datos (obligatorio)")
	n := fl.Int("n", 20000, "escrituras en bench")
	reads := fl.Int("reads", 20000, "lecturas aleatorias en bench")
	size := fl.Int("size", 1024, "tamaño del valor en bytes")
	rounds := fl.Int("rounds", 30, "rondas de corte en crash")
	seed := fl.Uint64("seed", 1, "semilla")
	jobs := fl.Int("jobs", 100000, "trabajos en el escenario")
	conc := fl.Int("conc", 1, "workers concurrentes en el escenario")
	batch := fl.Int("batch", 1, "1 = escritura individual; N = agrupar hasta N operaciones por commit")
	random := fl.Bool("random", false, "relleno pseudoaleatorio, no comprimible (para medir disco sin favorecer compresión)")
	fl.Parse(os.Args[2:])
	incompressible = *random

	if *dir == "" {
		fmt.Fprintln(os.Stderr, "falta -dir")
		os.Exit(2)
	}

	switch mode {
	case "scenario":
		runScenario(scenarioCfg{
			engine: *engine, dir: *dir, jobs: *jobs, conc: *conc, batch: *batch,
			metaSize: *size, seed: *seed,
		})
	case "bench":
		runBench(*engine, *dir, *n, *reads, *size)
	case "crash":
		runCrash(*engine, *dir, *rounds, *size, *seed)
	case "writer":
		runWriter(*engine, *dir, *size)
	default:
		fmt.Fprintln(os.Stderr, "modo desconocido:", mode)
		os.Exit(2)
	}
}
