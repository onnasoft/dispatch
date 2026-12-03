package cluster

import (
	"math/rand/v2"
	"time"
)

// Backoff devuelve el retardo antes del intento número attempt (desde 1). Crece
// exponencialmente desde base, se acota con max y aplica jitter: el resultado
// cae entre la mitad del tope y el tope. El jitter evita que muchos trabajos
// vencidos a la vez se reintenten sincronizados. Lo calcula el proponente (D-04),
// no la FSM, y el instante resultante viaja en el comando.
func Backoff(attempt int, base, max time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := base
	for i := 1; i < attempt && d < max; i++ {
		d *= 2
	}
	if d > max {
		d = max
	}
	half := d / 2
	return half + time.Duration(rand.Int64N(int64(d-half)+1))
}
