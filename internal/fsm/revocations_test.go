package fsm

import (
	"errors"
	"testing"
)

func TestRevokeAdminIsIdempotentAndValidated(t *testing.T) {
	s := NewState()
	if _, err := s.Apply(RevokeAdmin{Serial: "ABC"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(RevokeAdmin{Serial: "ABC"}); err != nil {
		t.Fatalf("revocar dos veces no debe fallar: %v", err)
	}
	if !s.AdminRevoked("ABC") || s.AdminRevoked("DEF") {
		t.Fatal("la revocación no se aplicó solo al serial indicado")
	}
	for _, bad := range []string{"", "abc", "XYZ", "0A:BC"} {
		if _, err := s.Apply(RevokeAdmin{Serial: bad}); !errors.Is(err, ErrInvalidCommand) {
			t.Fatalf("serial %q: %v; se esperaba ErrInvalidCommand", bad, err)
		}
	}
	if got := s.RevokedAdmins(); len(got) != 1 || got[0] != "ABC" {
		t.Fatalf("revocados: %v", got)
	}
}

func TestRevocationsSurviveSnapshot(t *testing.T) {
	s := NewState()
	s.Apply(RevokeAdmin{Serial: "B2"})
	s.Apply(RevokeAdmin{Serial: "A1"})
	b, err := s.EncodeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	r, err := DecodeSnapshot(b)
	if err != nil {
		t.Fatal(err)
	}
	if !r.AdminRevoked("A1") || !r.AdminRevoked("B2") {
		t.Fatalf("revocaciones perdidas en el snapshot: %v", r.RevokedAdmins())
	}
	again, _ := r.EncodeSnapshot()
	if string(again) != string(b) {
		t.Fatal("la codificación no es determinista con revocaciones")
	}
}
