package fsm

import (
	"errors"
	"testing"
)

func TestRegisterMemberStoresAndReplacesAddress(t *testing.T) {
	s := NewState()
	if _, err := s.Apply(RegisterMember{ID: "p1", HTTPAddr: "10.0.0.1:8443"}); err != nil {
		t.Fatal(err)
	}
	if a, ok := s.HTTPAddr("p1"); !ok || a != "10.0.0.1:8443" {
		t.Fatalf("dirección: %q, %v", a, ok)
	}
	if _, err := s.Apply(RegisterMember{ID: "p1", HTTPAddr: "10.0.0.9:8443"}); err != nil {
		t.Fatal(err)
	}
	if a, _ := s.HTTPAddr("p1"); a != "10.0.0.9:8443" {
		t.Fatalf("la dirección nueva no sustituyó a la anterior: %q", a)
	}
}

func TestRegisterMemberRejectsInvalidInput(t *testing.T) {
	s := NewState()
	for _, c := range []RegisterMember{
		{ID: "", HTTPAddr: "10.0.0.1:8443"},
		{ID: "p1", HTTPAddr: "sin-puerto"},
	} {
		if _, err := s.Apply(c); !errors.Is(err, ErrInvalidCommand) {
			t.Fatalf("%+v: %v; se esperaba ErrInvalidCommand", c, err)
		}
	}
	if len(s.HTTPAddrs()) != 0 {
		t.Fatal("un comando inválido no debe cambiar el estado")
	}
}

func TestSnapshotKeepsMemberAddresses(t *testing.T) {
	s := NewState()
	s.Apply(RegisterMember{ID: "p2", HTTPAddr: "10.0.0.2:8443"})
	s.Apply(RegisterMember{ID: "p1", HTTPAddr: "10.0.0.1:8443"})
	b, err := s.EncodeSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	r, err := DecodeSnapshot(b)
	if err != nil {
		t.Fatal(err)
	}
	got := r.HTTPAddrs()
	if got["p1"] != "10.0.0.1:8443" || got["p2"] != "10.0.0.2:8443" || len(got) != 2 {
		t.Fatalf("tras el snapshot: %v", got)
	}
	again, _ := r.EncodeSnapshot()
	if string(again) != string(b) {
		t.Fatal("la codificación no es determinista con miembros")
	}
}
