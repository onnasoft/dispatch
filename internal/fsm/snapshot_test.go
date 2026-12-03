package fsm

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

// buildRichState deja el estado con todos los tipos de trabajo: pendiente,
// completado, cancelado, reclamado con lease, y una clave de idempotencia.
func buildRichState(t *testing.T) *State {
	t.Helper()
	s := NewState()
	createJob(t, s, "pending", 3)
	createJob(t, s, "done", 3)
	createJob(t, s, "cancelled", 3)
	mustApply(t, s, CreateJob{JobID: "keyed", At: t0, MaxAttempts: 2, IdempotencyKey: "k1", Fingerprint: "f1", Request: req()})

	gen := claim(t, s, "done", "w1", t0)
	mustApply(t, s, CompleteJob{JobID: "done", Generation: gen, At: t0.Add(time.Second), StatusCode: 200, Result: res()})

	mustApply(t, s, CancelJob{JobID: "cancelled", At: t0})

	claim(t, s, "keyed", "w2", t0)
	return s
}

func TestSnapshotRoundTripPreservesState(t *testing.T) {
	s := buildRichState(t)
	b, err := s.EncodeSnapshot()
	if err != nil {
		t.Fatalf("EncodeSnapshot: %v", err)
	}
	r, err := DecodeSnapshot(b)
	if err != nil {
		t.Fatalf("DecodeSnapshot: %v", err)
	}

	jobs, keys := snapshot(s)
	rjobs, rkeys := snapshot(r)
	if !reflect.DeepEqual(jobs, rjobs) {
		t.Fatalf("trabajos distintos tras el ida y vuelta:\nantes=%+v\ndespués=%+v", jobs, rjobs)
	}
	if !reflect.DeepEqual(keys, rkeys) {
		t.Fatalf("claves de idempotencia distintas: antes=%v después=%v", keys, rkeys)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariantes tras restaurar: %v", err)
	}
}

func TestSnapshotEncodingIsDeterministic(t *testing.T) {
	s := buildRichState(t)
	first, err := s.EncodeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		again, err := s.EncodeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(first, again) {
			t.Fatalf("la codificación cambió entre llamadas (iteración %d)", i)
		}
	}
	r, err := DecodeSnapshot(first)
	if err != nil {
		t.Fatal(err)
	}
	reenc, err := r.EncodeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, reenc) {
		t.Fatal("decodificar y volver a codificar no reproduce los mismos bytes")
	}
}

func TestRestoreReadsFromReader(t *testing.T) {
	s := buildRichState(t)
	b, err := s.EncodeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	r, err := Restore(bytes.NewReader(b))
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if r.Len() != s.Len() {
		t.Fatalf("Len = %d, se esperaba %d", r.Len(), s.Len())
	}
}

// mutateDoc decodifica el snapshot, aplica la mutación y lo vuelve a codificar.
func mutateDoc(t *testing.T, b []byte, mutate func(d *snapshotDoc)) []byte {
	t.Helper()
	var d snapshotDoc
	if err := json.Unmarshal(b, &d); err != nil {
		t.Fatal(err)
	}
	mutate(&d)
	out, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestDecodeRejectsInvalidSnapshots(t *testing.T) {
	s := buildRichState(t)
	good, err := s.EncodeSnapshot()
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		data []byte
		want string
	}{
		{
			name: "json roto",
			data: good[:len(good)/2],
			want: "snapshot:",
		},
		{
			name: "versión desconocida",
			data: mutateDoc(t, good, func(d *snapshotDoc) { d.Version = 99 }),
			want: "no soportada",
		},
		{
			name: "trabajo duplicado",
			data: mutateDoc(t, good, func(d *snapshotDoc) { d.Jobs = append(d.Jobs, d.Jobs[0]) }),
			want: "duplicado",
		},
		{
			name: "clave apunta a trabajo inexistente",
			data: mutateDoc(t, good, func(d *snapshotDoc) { d.Keys[0].Entry.JobID = "fantasma" }),
			want: "inexistente",
		},
		{
			name: "estado inválido",
			data: mutateDoc(t, good, func(d *snapshotDoc) { d.Jobs[0].Status = "inventado" }),
			want: "trabajo",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := DecodeSnapshot(c.data)
			if err == nil {
				t.Fatal("se esperaba error y no lo hubo")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %q no contiene %q", err, c.want)
			}
		})
	}
}
