package cluster

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/onnasoft/dispatch/internal/fsm"
)

var at = time.Date(2026, 12, 2, 16, 0, 0, 0, time.UTC)

func TestCommandCodecRoundTripsEveryType(t *testing.T) {
	cmds := []fsm.Command{
		fsm.CreateJob{JobID: "j1", At: at, MaxAttempts: 3, IdempotencyKey: "k", Fingerprint: "f", Request: fsm.PayloadRef{SHA256: "h", Size: 9}},
		fsm.ClaimJob{JobID: "j1", NodeID: "n1", WorkerID: "w1", At: at, LeaseDuration: 30 * time.Second},
		fsm.RenewLease{JobID: "j1", Generation: 1, At: at, LeaseDuration: time.Second},
		fsm.ExpireLease{JobID: "j1", Generation: 1, At: at, AvailableAt: at.Add(time.Second)},
		fsm.CompleteJob{JobID: "j1", Generation: 1, At: at, StatusCode: 200, Result: fsm.PayloadRef{SHA256: "r", Size: 1}},
		fsm.RetryJob{JobID: "j1", Generation: 1, At: at, AvailableAt: at.Add(time.Minute), StatusCode: 503, Error: "x"},
		fsm.FailJob{JobID: "j1", Generation: 1, At: at, StatusCode: 400, Error: "y"},
		fsm.CancelJob{JobID: "j1", At: at},
	}
	for _, c := range cmds {
		b, err := encodeCommand(c)
		if err != nil {
			t.Fatalf("encode %T: %v", c, err)
		}
		got, err := decodeCommand(b)
		if err != nil {
			t.Fatalf("decode %T: %v", c, err)
		}
		if !reflect.DeepEqual(got, c) {
			t.Fatalf("%T: ida y vuelta distinta:\n%+v\n%+v", c, c, got)
		}
	}
}

func TestDecodeRejectsUnknownOrMalformedCommands(t *testing.T) {
	for _, in := range []string{`{"t":"Inventado","b":{}}`, `no es json`, `{"t":"CreateJob","b":"no-objeto"}`} {
		_, err := decodeCommand([]byte(in))
		if !errors.Is(err, fsm.ErrInvalidCommand) {
			t.Fatalf("decodeCommand(%q) = %v; se esperaba ErrInvalidCommand", in, err)
		}
	}
}
