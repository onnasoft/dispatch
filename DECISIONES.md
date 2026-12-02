# Atlas Dispatch — Registro de decisiones (Fase 0)

Este documento fija las decisiones necesarias antes de implementar. Los demás documentos deben alinearse con él; si hay contradicción, prevalece este archivo.

Estado de cada decisión:
- **Aceptada**: decidida por el responsable del proyecto.
- **Propuesta**: decisión de diseño pendiente de revisión. Se puede cambiar antes de implementar la Fase 1.

## D-01 — Arquitectura: cluster de tres nodos con Raft (Aceptada)

Dispatch es un cluster de tres nodos votantes que usa `hashicorp/raft` para consenso. No usa PostgreSQL, Redis, NATS ni Kafka, ni como dependencia obligatoria ni opcional.

Referencias: `GUIA.md` y `MODELODATOS.md`. El modelo de proceso único con PostgreSQL de `README.md` queda descartado.

## D-02 — Topología de nodos (Propuesta)

- Cada nodo tiene API, workers HTTP, participante Raft y almacenamiento local.
- Cualquier nodo acepta `POST`; si no es líder, reenvía la operación al líder por RPC interna. El cliente nunca recibe una redirección.
- En despliegue real, los nodos deben estar en máquinas o zonas distintas. Tres procesos en una misma máquina sirven para probar fallos de proceso, no de máquina.

## D-03 — Estados de trabajo (Propuesta)

Estados: `pending`, `processing`, `completed`, `failed`, `cancelled`.

- Los reintentos se representan como `pending` con `available_at` en el futuro. No existe estado `retrying`.
- Transiciones válidas (cualquier otra se rechaza en la FSM):
  - `pending → processing` (`ClaimJob`)
  - `processing → processing` (`RenewLease`)
  - `processing → completed` (`CompleteJob`)
  - `processing → pending` (`RetryJob`, también al expirar un lease con intentos restantes)
  - `processing → failed` (`FailJob`, o expiración sin intentos restantes)
  - `pending → cancelled` y `processing → cancelled` (`CancelJob`)

## D-04 — Tiempo: el reloj viaja en los comandos (Propuesta)

La FSM nunca lee el reloj local. Cada comando lleva el campo `at`, asignado por el nodo que propone el comando antes de enviarlo a Raft.

- `ClaimJob` y `RenewLease` incluyen `lease_duration`; la FSM fija `expires_at = at + lease_duration`.
- `ExpireLease` solo se aplica si `at >= expires_at` y `generation` coincide con la del lease actual.
- Riesgo asumido: si el reloj del proponente va adelantado, un lease puede expirar antes de tiempo. La fencing token impide que el worker antiguo corrompa el estado, pero sí puede causar una ejecución HTTP duplicada (ya cubierta por D-08). Se mitiga con sincronización NTP y monitorizando la deriva de reloj.

## D-05 — Generación de identificadores (Propuesta)

El nodo que recibe la petición genera el ID del trabajo (UUIDv7) antes de proponer `CreateJob`. El ID viaja dentro del comando. La FSM no genera valores aleatorios.

## D-06 — Protocolo de payloads (Propuesta)

Los cuerpos de petición y respuesta no entran en el log de Raft. Se almacenan como blobs direccionados por contenido (SHA-256).

Secuencia de `POST /api/v1/requests`:

1. Validar esquema, URL, protocolo y tamaño del cuerpo (límite configurable; por defecto 1 MiB).
2. Calcular SHA-256 y escribir el blob en el almacenamiento local, con `fsync`.
3. Replicar el blob a los peers. Se considera durable al tener confirmación de una mayoría (incluido el nodo receptor). Cada peer verifica el checksum antes de confirmar.
4. Proponer `CreateJob` a Raft con la referencia `{sha256, size}`.
5. Tras el commit de Raft, responder `202 Accepted`.

Si el paso 3 no alcanza mayoría, o el paso 4 no se confirma, se responde `503 Service Unavailable`. Un blob sin trabajo que lo referencie se elimina tras un periodo de gracia configurable (por defecto 1 h).

Los resultados siguen el mismo mecanismo. La FSM guarda solo la referencia al blob, el código de estado y los metadatos.

## D-07 — Idempotencia en la creación (Propuesta)

- `POST /api/v1/requests` acepta el header opcional `Idempotency-Key`.
- La FSM mantiene un índice único clave → ID de trabajo, con retención configurable (por defecto 24 h, medida con `at` del comando).
- Un segundo `CreateJob` con la misma clave devuelve el mismo ID, sin crear un trabajo nuevo.
- El ámbito de la clave es global (no hay autenticación en Dispatch).

## D-08 — Semántica de ejecución y reintentos (Propuesta)

- Semántica `at-least-once`. Ningún documento debe prometer exactamente una ejecución.
- Por defecto solo se reintentan automáticamente los métodos idempotentes: `GET`, `HEAD`, `PUT`, `DELETE`, `OPTIONS`.
- `POST` y `PATCH` no se reintentan automáticamente salvo que la solicitud lo declare explícitamente con `"retry_unsafe": true`.
- Errores recuperables: timeout, error de conexión, HTTP 429, 502, 503, 504.
- Errores permanentes: 4xx distintos de 429 y errores de validación. Un 4xx de la petición remota se registra como respuesta válida, no como error de transporte.
- Backoff exponencial con jitter; `max_retries` por solicitud, con límite global de configuración.

## D-09 — Concurrencia en la primera versión (Propuesta)

- Los límites de concurrencia (global y por host) se aplican **por nodo** en la primera versión.
- Los límites coordinados entre nodos del cluster se aplazan a una fase posterior.

## D-10 — Contrato de API v1 (Propuesta)

| Método | Ruta | Descripción |
|---|---|---|
| `POST` | `/api/v1/requests` | Crea trabajo. `202` tras commit; `503` sin quórum o líder. |
| `GET` | `/api/v1/requests/{id}` | Estado y metadatos del trabajo. |
| `GET` | `/api/v1/requests/{id}/result` | Respuesta remota almacenada (código, headers, cuerpo, duración, intentos). |
| `POST` | `/api/v1/requests/{id}/cancel` | Cancela un trabajo `pending` o `processing`. |
| `GET` | `/metrics` | Métricas Prometheus. |

Las rutas de administración del cluster (alta y baja de nodos) quedan fuera de la primera versión.

## D-11 — Protección SSRF (Propuesta)

- La validación se hace en el momento de la conexión: un `Control` del `net.Dialer` comprueba la IP efectiva, no solo la resolución DNS previa.
- Bloqueados por defecto: loopback, redes privadas, link-local (incluido `169.254.169.254`), y direcciones de metadata cloud.
- Cada redirección se valida con las mismas reglas.
- Solo `http` y `https`. Límites configurables de tamaño de respuesta y tiempo total.

## Pendientes no bloqueantes

- Cifrado de payloads en reposo y TLS con autenticación mutua entre nodos: Fase 6.
- Política de retención de resultados: se define en Fase 5.
- Formato concreto del almacenamiento local (BoltDB u otro): se decide en Fase 2 tras una prueba comparativa.
