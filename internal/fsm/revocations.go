package fsm

import (
	"fmt"
	"sort"
	"strings"
)

// RevokeAdmin marca como revocado el serial de un certificado de administrador.
// El serial va normalizado (mayúsculas hexadecimales, sin ceros a la izquierda).
// Un certificado revocado deja de dar acceso a las rutas de administración, en
// todos los nodos, a partir de la entrada que lo revoca.
type RevokeAdmin struct {
	Serial string
}

func (RevokeAdmin) isCommand() {}

// validSerial comprueba que el serial ya esté normalizado.
func validSerial(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for _, r := range s {
		if !strings.ContainsRune("0123456789ABCDEF", r) {
			return false
		}
	}
	return true
}

func (s *State) revokeAdmin(c RevokeAdmin) error {
	if !validSerial(c.Serial) {
		return fmt.Errorf("%w: serial %q no normalizado", ErrInvalidCommand, c.Serial)
	}
	s.revoked[c.Serial] = struct{}{}
	return nil
}

// AdminRevoked dice si un serial de administrador está revocado.
func (s *State) AdminRevoked(serial string) bool {
	_, ok := s.revoked[serial]
	return ok
}

// RevokedAdmins devuelve los seriales revocados, ordenados.
func (s *State) RevokedAdmins() []string {
	out := make([]string, 0, len(s.revoked))
	for k := range s.revoked {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
