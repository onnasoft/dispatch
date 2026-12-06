package fsm

import (
	"fmt"
	"net"
)

// RegisterMember fija la dirección HTTP de un miembro del cluster. Raft guarda solo
// la dirección de Raft, así que la HTTP viaja en el log. El nodo solo puede
// registrar su propia dirección: esa comprobación la hace la capa HTTP con el
// certificado, antes de proponer el comando.
type RegisterMember struct {
	ID       string
	HTTPAddr string
}

func (RegisterMember) isCommand() {}

// registerMember valida y guarda la dirección. Una dirección nueva sustituye a la
// anterior del mismo miembro.
func (s *State) registerMember(c RegisterMember) error {
	if c.ID == "" {
		return fmt.Errorf("%w: miembro sin ID", ErrInvalidCommand)
	}
	if _, _, err := net.SplitHostPort(c.HTTPAddr); err != nil {
		return fmt.Errorf("%w: dirección HTTP %q: %v", ErrInvalidCommand, c.HTTPAddr, err)
	}
	s.members[c.ID] = c.HTTPAddr
	return nil
}

// HTTPAddr devuelve la dirección HTTP registrada de un miembro.
func (s *State) HTTPAddr(id string) (string, bool) {
	a, ok := s.members[id]
	return a, ok
}

// HTTPAddrs devuelve una copia de todas las direcciones HTTP registradas.
func (s *State) HTTPAddrs() map[string]string {
	out := make(map[string]string, len(s.members))
	for id, a := range s.members {
		out[id] = a
	}
	return out
}
