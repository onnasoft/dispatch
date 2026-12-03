// Package execution ejecuta trabajos como peticiones HTTP salientes: transporte
// compartido, validación SSRF de cada conexión (D-11), clasificación de errores
// (D-08) y límites por host.
package execution

import (
	"errors"
	"net/netip"
	"syscall"
)

// ErrForbiddenDestination indica que la IP efectiva de una conexión no está
// permitida. No es recuperable: el mismo destino seguirá bloqueado.
var ErrForbiddenDestination = errors.New("destino no permitido")

// blocked son los rangos a los que nunca se conecta el ejecutor por defecto
// (README, sección 11). La metadata cloud (169.254.169.254) cae en link-local.
var blocked = mustPrefixes(
	"0.0.0.0/8",      // "esta red"
	"10.0.0.0/8",     // privada
	"100.64.0.0/10",  // espacio compartido (CGNAT), suele ser interno
	"127.0.0.0/8",    // loopback
	"169.254.0.0/16", // link-local y metadata cloud
	"172.16.0.0/12",  // privada
	"192.168.0.0/16", // privada
	"224.0.0.0/4",    // multicast
	"240.0.0.0/4",    // reservada
	"::/128",         // no especificada
	"::1/128",        // loopback
	"fc00::/7",       // privada única local
	"fe80::/10",      // link-local
	"ff00::/8",       // multicast
)

// nat64 es el prefijo de traducción NAT64: un destino 64:ff9b::a.b.c.d alcanza
// la IPv4 a.b.c.d, así que se valida esa IPv4.
var nat64 = netip.MustParsePrefix("64:ff9b::/96")

// Policy decide qué direcciones pueden recibir conexiones salientes.
type Policy struct {
	// Allow lista excepciones explícitas, que se aceptan aunque estén bloqueadas.
	// Vacío en producción. Lo usan las pruebas para llegar a un servidor local.
	Allow []netip.Prefix
}

// Check devuelve ErrForbiddenDestination si la dirección no es pública.
func (p Policy) Check(a netip.Addr) error {
	a = a.WithZone("").Unmap()
	if !a.IsValid() {
		return ErrForbiddenDestination
	}
	if nat64.Contains(a) {
		b := a.As16()
		a = netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]})
	}
	for _, pre := range p.Allow {
		if pre.Contains(a) {
			return nil
		}
	}
	for _, pre := range blocked {
		if pre.Contains(a) {
			return ErrForbiddenDestination
		}
	}
	return nil
}

// Control es la función para net.Dialer.Control. Se ejecuta en cada conexión,
// con la IP ya resuelta, así que cubre el DNS que cambia entre validación y
// conexión, y cada redirección.
func (p Policy) Control(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return ErrForbiddenDestination
	}
	return p.Check(ap.Addr())
}

func mustPrefixes(list ...string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(list))
	for _, s := range list {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}
