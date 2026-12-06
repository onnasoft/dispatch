package fsm

import (
	"errors"
	"testing"
)

func TestRevokeCertIsIdempotentAndValidated(t *testing.T) {
	s := NewState()
	if _, err := s.Apply(RevokeCert{Serial: "ABC"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(RevokeCert{Serial: "ABC"}); err != nil {
		t.Fatalf("revocar dos veces no debe fallar: %v", err)
	}
	if !s.CertRevoked("ABC") || s.CertRevoked("DEF") {
		t.Fatal("la revocación no se aplicó solo al serial indicado")
	}
	for _, bad := range []string{"", "abc", "XYZ", "0A:BC"} {
		if _, err := s.Apply(RevokeCert{Serial: bad}); !errors.Is(err, ErrInvalidCommand) {
			t.Fatalf("serial %q: %v; se esperaba ErrInvalidCommand", bad, err)
		}
	}
	if got := s.RevokedCerts(); len(got) != 1 || got[0] != "ABC" {
		t.Fatalf("revocados: %v", got)
	}
}

func TestRevocationsSurviveSnapshot(t *testing.T) {
	s := NewState()
	s.Apply(RevokeCert{Serial: "B2"})
	s.Apply(RevokeCert{Serial: "A1"})
	b, err := s.EncodeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	r, err := DecodeSnapshot(b)
	if err != nil {
		t.Fatal(err)
	}
	if !r.CertRevoked("A1") || !r.CertRevoked("B2") {
		t.Fatalf("revocaciones perdidas en el snapshot: %v", r.RevokedCerts())
	}
	again, _ := r.EncodeSnapshot()
	if string(again) != string(b) {
		t.Fatal("la codificación no es determinista con revocaciones")
	}
}
