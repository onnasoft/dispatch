# Atlas Dispatch

**Ejecución asíncrona, persistente y distribuida de peticiones HTTP.**

Atlas Dispatch es un componente de OnnaSoft Atlas. Recibe solicitudes HTTP, las acepta solo después de haberlas persistido de forma replicada, responde `202 Accepted` y las ejecuta en segundo plano mediante workers que reutilizan conexiones HTTP. El estado de cada trabajo se mantiene en un cluster de tres nodos que usa consenso Raft, sin bases de datos ni brokers externos.

> **Estado del proyecto:** en desarrollo. Cerradas: Fase 0 (decisiones) y Fase 1 (modelo de trabajos y máquina de estados, con tests). Implementadas con puntos abiertos: Fase 2 (almacenamiento; benchmark de motores pendiente de corrección), Fase 3 (cluster Raft de tres nodos), Fase 4 (integración de trabajos) y Fase 5 (ejecución HTTP con validación SSRF; sin fetch de blobs entre nodos). La fase 6 es diseño pendiente. Ninguna funcionalidad descrita como futura debe darse por implementada.

---

## Índice

1. [Objetivo](#1-objetivo)
2. [Alcance](#2-alcance)
3. [Arquitectura](#3-arquitectura)
4. [Decisiones de diseño](#4-decisiones-de-diseño)
5. [Modelo de datos](#5-modelo-de-datos)
6. [Máquina de estados](#6-máquina-de-estados)
7. [Protocolo de payloads](#7-protocolo-de-payloads)
8. [Semántica de ejecución y fallos](#8-semántica-de-ejecución-y-fallos)
9. [API v1](#9-api-v1)
10. [Ejecución HTTP](#10-ejecución-http)
11. [Seguridad](#11-seguridad)
12. [Configuración por defecto](#12-configuración-por-defecto)
13. [Observabilidad](#13-observabilidad)
14. [Estructura del repositorio](#14-estructura-del-repositorio)
15. [Roadmap detallado](#15-roadmap-detallado)
16. [Consideraciones y riesgos](#16-consideraciones-y-riesgos)
17. [Resultados esperados](#17-resultados-esperados)
18. [Comparación con una cola tradicional](#18-comparación-con-una-cola-tradicional)
19. [Tecnologías](#19-tecnologías)
20. [Principios de diseño](#20-principios-de-diseño)

---

## 1. Objetivo

Cuando Atlas necesita consultar una URL, no debe esperar a que termine la petición HTTP para continuar su procesamiento. Le entrega la solicitud a Dispatch, que:

1. Recibe la petición y valida que pueda ejecutarse.
2. Persiste el payload y el trabajo de forma replicada en el cluster.
3. Responde `202 Accepted` con un identificador y una URL de estado.
4. Despacha la petición a un worker disponible.
5. Almacena la respuesta remota.
6. Gestiona reintentos, timeouts y recuperación tras fallos.

La ejecución es independiente del ciclo de vida del cliente que la originó.

**Principio rector:** la prioridad es la corrección. Si Dispatch no puede garantizar la integridad de una operación, prefiere no ejecutarla y responder un error temporal.

## 2. Alcance

### Dentro del alcance

- Recepción de solicitudes HTTP con respuesta `202` tras confirmar persistencia.
- Ejecución asíncrona con pool de workers.
- Persistencia replicada en un cluster de tres nodos (Raft).
- Reclamación exclusiva de trabajos mediante leases y fencing tokens.
- Reintentos con backoff exponencial y jitter, según clasificación de errores.
- Reutilización de conexiones HTTP (Keep-Alive).
- Límites de concurrencia por nodo y por host.
- Almacenamiento de respuestas, con límites de tamaño.
- Recuperación de trabajos tras caídas de nodos o workers.
- Métricas Prometheus y logs estructurados.

### Fuera del alcance

- Autenticación, autorización, gestión de usuarios, identidades y API keys. Corresponden a los componentes que consumen Dispatch o a la infraestructura externa.
- API Gateway general: rate limiting como plataforma, transformación compleja, balanceo entre servicios, service discovery.
- Gestión de certificados para clientes.
- Interfaz administrativa compleja. Basta con métricas y endpoints de consulta.
- Motores de crawling, extracción de documentos e indexación.
- Workflows, scheduling avanzado, priorización sofisticada, procesamiento batch.

## 3. Arquitectura

```text
                     Atlas Core
                          |
                          v
          +---------------+----------------+
          |               |                |
          v               v                v
     +---------+     +---------+      +---------+
     | Nodo A  |<--->| Nodo B  |<---->| Nodo C  |     Raft (consenso)
     |---------|     |---------|      |---------|
     | API     |     | API     |      | API     |
     | FSM     |     | FSM     |      | FSM     |
     | Blobs   |     | Blobs   |      | Blobs   |
     | Workers |     | Workers |      | Workers |
     +----+----+     +----+----+      +----+----+
          |               |                |
          +---------------+----------------+
                          |
                          v
              HTTP client (Keep-Alive)
                          |
                          v
                  Servidores remotos
```

- Cualquier nodo acepta `POST`. Si no es líder, reenvía la operación al líder por RPC interna. El cliente nunca recibe una redirección.
- Todos los nodos pueden ejecutar workers. El líder no ejecuta trabajos de forma especial.
- Los blobs (payloads) se replican a una mayoría de nodos antes de confirmar el trabajo.

### Componentes

| Componente | Responsabilidad |
|---|---|
| API | Recibir solicitudes, validarlas, reenviar al líder y exponer estado y resultados. |
| Consensus (Raft) | Elección de líder, replicación del log y confirmación por quórum. |
| FSM | Estado de trabajos. Transiciones deterministas y validadas. |
| Blob store | Almacenamiento local direccionado por SHA-256 de payloads y resultados. |
| Scheduler | Selecciona trabajos disponibles y controla concurrencia. |
| Worker pool | Ejecuta las peticiones HTTP fuera de la FSM. |
| HTTP transport | Conexiones reutilizables con límites y validación SSRF en el momento de conectar. |
| Retry policy | Clasifica errores y programa reintentos con backoff y jitter. |
| Metrics | Exposición de métricas y logs. |

### Cluster de tres nodos

| Nodos | Quórum | Fallos tolerados |
|---:|---:|---:|
| 1 | 1 | 0 |
| 3 | 2 | 1 |
| 5 | 3 | 2 |
| 7 | 4 | 3 |

Se empieza con tres nodos votantes, distribuidos en máquinas o zonas distintas. Tres procesos en una misma máquina sirven para probar fallos de proceso, no de máquina.

## 4. Decisiones de diseño

Cada decisión tiene estado **Aceptada** (decidida por el responsable del proyecto) o **Propuesta** (diseño pendiente de revisión antes de la fase que la necesite).

| ID | Decisión | Estado | Motivo |
|---|---|---|---|
| D-01 | Cluster de tres nodos con `hashicorp/raft`. Sin PostgreSQL, Redis, NATS ni Kafka. | Aceptada | Un único sistema que gestiona su propio estado y recuperación. Sin dependencias operativas externas. |
| D-02 | Cualquier nodo acepta `POST` y reenvía al líder por RPC interna. | Propuesta | El cliente no necesita conocer el líder. |
| D-03 | Estados: `pending`, `processing`, `completed`, `failed`, `cancelled`. Los reintentos son `pending` con `available_at`. No hay estado `retrying`. | Propuesta | Menos estados, menos transiciones que validar. |
| D-04 | Cada comando lleva el instante `at` asignado por el proponente. La FSM nunca lee el reloj local. | Propuesta | Todas las réplicas aplican exactamente el mismo resultado. |
| D-05 | El ID del trabajo (UUIDv7) lo genera el nodo receptor antes de proponer `CreateJob`. | Propuesta | La FSM no genera valores aleatorios. |
| D-06 | Payloads direccionados por SHA-256, replicados a una mayoría antes del commit. Nunca en el log de Raft. | Propuesta | Mantiene el log de consenso pequeño y el `202` con durabilidad real. |
| D-07 | `Idempotency-Key` opcional, con huella (hash canónico) de la petición. Un replay con la misma clave y huella devuelve el mismo trabajo; con otra huella, `409`. Retención de 24 h, medida con `at`. | Propuesta | Evita trabajos duplicados ante reintentos del cliente sin aceptar en silencio una petición distinta. |
| D-08 | Semántica `at-least-once`. `POST` y `PATCH` no se reintentan automáticamente salvo `"retry_unsafe": true`. | Propuesta | Un fallo de conexión no demuestra que el servidor remoto no ejecutó la operación. |
| D-09 | Límites de concurrencia por nodo en la primera versión. Límites coordinados por el cluster, posteriores. | Propuesta | Evita coordinación extra en la primera versión. |
| D-10 | Contrato de API v1 (ver sección 9). | Propuesta | Superficie mínima y orientada a ejecución asíncrona. |
| D-11 | Validación SSRF en el `Control` del `net.Dialer`, sobre la IP efectiva, y revalidación en cada redirección. | Propuesta | Una validación DNS previa no basta: el nombre puede resolver de otro modo al conectar. |

## 5. Modelo de datos

### Job

| Campo | Descripción |
|---|---|
| ID | Identificador único (UUIDv7). |
| Status | Estado actual (sección 6). |
| Attempts | Número de intentos iniciados. |
| MaxAttempts | Máximo de intentos. |
| CreatedAt, UpdatedAt | Marcas de tiempo tomadas de los comandos. |
| AvailableAt | Instante a partir del cual puede reclamarse. |
| Lease | Concesión vigente: `NodeID`, `WorkerID`, `ExpiresAt`, `Generation`. |
| Generation | Última generación emitida. Sobrevive a la pérdida del lease. |
| Version | Contador de cambios aplicados. |
| IdempotencyKey | Opcional (D-07). Se guarda junto con la huella de la petición original. |
| Request | Referencia al payload de la petición (`SHA256`, `Size`). |
| Result | Referencia al payload de la respuesta, si existe. |
| ResultStatusCode | Código HTTP recibido, si existe. |
| LastError | Último error registrado. |
| History | Lista de intentos (`Attempt`). |

### Attempt

Historial de cada ejecución: número, nodo, worker, generación, instantes de inicio y fin, duración, código HTTP, error y resultado (`completed`, `retry`, `failed`, `lease_expired`, `cancelled`). **No almacena cuerpos HTTP.**

### Payload

Cuerpo de petición o respuesta, direccionado por SHA-256. Los metadatos del trabajo solo contienen la referencia.

### Estado replicado

La FSM mantiene dos mapas: trabajos por ID y claves de idempotencia hacia ID de trabajo.

## 6. Máquina de estados

### Estados

| Estado | Significado |
|---|---|
| `pending` | Esperando ejecución. Incluye reintentos programados (`AvailableAt` en el futuro). |
| `processing` | Concesión activa asignada a un worker. |
| `completed` | Respuesta remota recibida y registrada. Terminal. |
| `failed` | Sin más intentos o error permanente. Terminal. |
| `cancelled` | Cancelado por el cliente o el operador. Terminal. |

### Transiciones válidas

| Desde | Comando | Hacia | Condiciones |
|---|---|---|---|
| (nuevo) | `CreateJob` | `pending` | ID nuevo; `MaxAttempts ≥ 1`; payload presente. Con clave repetida, no crea nada. |
| `pending` | `ClaimJob` | `processing` | `at ≥ AvailableAt`; `Attempts < MaxAttempts`. Incrementa `Generation` y `Attempts`. |
| `processing` | `RenewLease` | `processing` | Generación vigente; `at < ExpiresAt`. |
| `processing` | `ExpireLease` | `pending` / `failed` | Generación vigente; `at ≥ ExpiresAt`; `AvailableAt ≥ at` (backoff con jitter, D-08). Pasa a `failed` si no quedan intentos. |
| `processing` | `CompleteJob` | `completed` | Generación vigente; `at < ExpiresAt`. |
| `processing` | `RetryJob` | `pending` | Generación vigente; `at < ExpiresAt`; `AvailableAt ≥ at`; quedan intentos. |
| `processing` | `FailJob` | `failed` | Generación vigente; `at < ExpiresAt`. |
| `pending`, `processing` | `CancelJob` | `cancelled` | El lease, si existe, se cierra. |

Cualquier otra combinación se rechaza sin modificar el estado.

### Reglas de la FSM

- Determinista: no lee el reloj, no genera aleatoriedad, no consulta servicios externos.
- Los efectos externos (peticiones HTTP) ocurren fuera de la FSM. Sus resultados se registran mediante nuevos comandos.
- Los comandos de un worker llevan la generación de su concesión. Una generación distinta a la vigente se rechaza (fencing token).
- En el instante exacto de vencimiento el lease ya está vencido.
- Los instantes deben serializarse sin lectura monotónica, en UTC, para que todas las réplicas vean el mismo valor.

### Ciclo de vida típico

```text
CreateJob ──> pending ──ClaimJob──> processing ──CompleteJob──> completed
                 ^                      │
                 │      RetryJob        ├──FailJob──────────> failed
                 └──────────────────────┤
                 │   ExpireLease        │
                 └──(si quedan intentos)┴──(si no)──────────> failed

Cualquier estado no terminal ──CancelJob──> cancelled
```

## 7. Protocolo de payloads

Los cuerpos no entran en el log de Raft.

### Escritura (`POST /api/v1/requests`)

1. Validar esquema, URL, protocolo y tamaño del cuerpo (límite configurable).
2. Calcular SHA-256 y escribir el blob en el almacenamiento local, con `fsync`.
3. Replicar el blob a los peers. Se considera durable al recibir confirmación de una mayoría (incluido el receptor). Cada peer verifica el checksum antes de confirmar.
4. Proponer `CreateJob` a Raft con la referencia `{sha256, size}`.
5. Tras el commit, responder `202 Accepted`.

Si el paso 3 no alcanza mayoría, o el paso 4 no se confirma, se responde `503 Service Unavailable`.

### Limpieza

Un blob sin trabajo que lo referencie se elimina tras un periodo de gracia (por defecto 1 h). Esto cubre los blobs huérfanos de escrituras que fallaron después de replicar.

### Resultados

El mismo mecanismo se aplica a las respuestas. La FSM guarda solo la referencia, el código de estado y los metadatos.

## 8. Semántica de ejecución y fallos

### Garantía

**At-least-once.** Dispatch nunca garantiza que una petición HTTP externa se ejecute exactamente una vez. El estado de Dispatch sí está protegido contra escrituras de workers obsoletos gracias a las generaciones.

El ejemplo que lo ilustra: un worker envía un `POST`, el servidor remoto lo procesa, el worker cae antes de registrar el resultado, Dispatch recupera el trabajo y otro worker puede volver a enviarlo. Por eso los métodos no idempotentes no se reintentan sin una política explícita (D-08).

### Comportamiento ante fallos

| Fallo | Comportamiento |
|---|---|
| Caída del líder | Los followers eligen nuevo líder. Las operaciones pendientes se reintentan contra él. No se aceptan escrituras sin quórum. |
| Caída de un follower | El cluster sigue operando si conserva quórum. Al volver, se sincroniza (log o snapshot). |
| Pérdida de quorum | Se devuelve `503` a las escrituras. Ningún nodo aislado acepta trabajos por su cuenta. |
| Caída de un worker | Su lease expira. `ExpireLease` libera el trabajo, que se reintenta si quedan intentos. |
| Worker obsoleto que vuelve | Sus comandos se rechazan por generación. Su petición HTTP, si ya salió, no puede detenerse. |
| Reinicio completo del cluster | Se recupera el log y los snapshots de disco. Los leases vencidos se expiran al reanudar. |
| Partición de red | La mayoría sigue operando. La minoría no acepta escrituras. Al curarse, la minoría se sincroniza. |

### Idempotencia

Si el cliente envía `Idempotency-Key`, un reintento de creación devuelve el mismo trabajo sin duplicarlo. Ese reintento no garantiza que el destino remoto solo reciba la petición una vez; eso depende del destino.

## 9. API v1

El contrato completo está en [`docs/openapi.yaml`](docs/openapi.yaml). Lo que sigue es el resumen; si algo no coincide, manda el código y el OpenAPI.

Todo va por HTTPS y la API exige un certificado de cliente de la CA del cluster. Sin certificado responde `401`; con certificado de nodo, `403` (un nodo solo entra para reenviar, ver más abajo); con certificado revocado, `403`. Los certificados de cliente se emiten con `dispatch-pki client-req` y `client-sign`, igual que los de administrador (ver «Certificados de cliente»).

Para operar desde la línea de comandos está `dispatchctl`, que sustituye a los `curl`:

```
export DISPATCHCTL_URL=https://n1.internal:8443,https://n2.internal:8443,https://n3.internal:8443  # si el primero no es el líder, prueba el siguiente
export DISPATCHCTL_CA=pki/ca.pem
export DISPATCHCTL_CERT=clientes/app-facturas.pem
export DISPATCHCTL_KEY=clientes/app-facturas.key

dispatchctl submit peticion.json          # imprime el id e índice para leer tras la escritura
dispatchctl status -min-index 42 <id>
dispatchctl result -o salida.bin <id>
dispatchctl cancel <id>
```

### Crear trabajo

`POST /api/v1/requests`, con cabecera opcional `Idempotency-Key` (máximo 255 caracteres).

```json
{
  "method": "GET",
  "url": "https://example.com/documentation",
  "headers": { "Accept": "text/html" },
  "body": "",
  "options": { "max_attempts": 3, "retry_unsafe": false }
}
```

Los campos desconocidos se rechazan. `max_attempts` va de 1 a 10 (por defecto 3). `retry_unsafe` permite reintentar POST y PATCH tras un timeout, aunque pueda duplicar efectos en el destino.

Respuesta `202` (o `200` si es replay de una `Idempotency-Key`):

```json
{ "id": "0198...", "created": true }
```

| Código | Cuándo |
|---|---|
| `202` | Trabajo persistido y confirmado. El `202` sale después del commit de Raft y de la replicación del payload. |
| `200` | Replay de una `Idempotency-Key` con la misma petición. No crea otro trabajo. |
| `400` | Validación fallida. La respuesta incluye `field`, el campo que la causó. |
| `409` | La `Idempotency-Key` ya se usó con otra petición. |
| `413` | Petición demasiado grande. |
| `503` | Sin quórum, sin líder o cola llena. Con cola llena incluye `Retry-After: 1`. |

Si el nodo que recibe la petición no es el líder, la reenvía. Un solo salto.

El `202` incluye la cabecera `X-Dispatch-Index`: el índice del log donde quedó confirmado el trabajo. Un cliente que quiera leer su propia escritura la envía como `X-Dispatch-Min-Index` en la consulta. Ver "Consultar estado".

### Consultar estado

`GET /api/v1/requests/{id}`

Sin cabeceras, la consulta se sirve desde el nodo que la recibe. Si ese nodo va atrasado, espera hasta 500 ms a ponerse al día antes de responder `404`, y solo si el trabajo podría estar en ese tramo. Un trabajo inexistente con el nodo al día responde `404` sin esperar.

Con `X-Dispatch-Min-Index: <índice>` (el valor de `X-Dispatch-Index` del `POST`), el nodo espera hasta 500 ms a aplicar ese índice. Si lo consigue, responde normalmente y el trabajo existe. Si no, reenvía la consulta al líder. Si el propio nodo ya es el líder y no llega a aplicarlo, responde `503` con `Retry-After: 1`. Un valor que no sea un entero sin signo responde `400`.

Limitación sin cabecera: un follower que aún no conoce el commit más reciente del líder puede responder `404` a un trabajo que ya existe. Solo la cabecera `X-Dispatch-Min-Index` cierra esa ventana.

```json
{
  "id": "0198...",
  "status": "completed",
  "attempts": 1,
  "max_attempts": 3,
  "created_at": "2026-12-02T15:00:00Z",
  "updated_at": "2026-12-02T15:00:02Z",
  "available_at": "2026-12-02T15:00:00Z",
  "last_error": "",
  "result_status_code": 200,
  "has_result": true
}
```

Los estados son `pending`, `processing`, `completed`, `failed` y `cancelled`.

### Consultar resultado

`GET /api/v1/requests/{id}/result`

Devuelve el cuerpo crudo de la respuesta remota, con el código HTTP remoto en la cabecera `X-Result-Status`. Responde `404` si el trabajo no existe o aún no tiene resultado. Si el nodo no tiene el blob, lo pide a sus peers. Si nadie lo tiene, responde `503`.

### Cancelar

`POST /api/v1/requests/{id}/cancel`

Cancela un trabajo `pending` o `processing`. Responde `202` con `{ "id", "status": "cancelled" }`. Si el trabajo ya es terminal, responde `409`.

### Métricas

`GET /metrics` (formato Prometheus). **Requiere certificado de nodo** (mTLS). Sin él responde `401`. Las métricas y su significado están en la sección 13.

### Endpoints internos

`/internal/blobs/{sha}` (GET y PUT), `/internal/keyring` y `/internal/status`. Solo para los peers, con certificado de nodo. Están en el OpenAPI.

### Administración del cluster

La alta y baja de nodos se hacen por HTTP, bajo `/internal/members`, con **certificado de administrador** (no de nodo). Con `dispatchctl` (las variables `DISPATCHCTL_*` apuntan al certificado de administrador):

```
dispatchctl members
dispatchctl add-member -id n4 -address 10.0.0.4:7000
dispatchctl remove-member -id n4
```

Por HTTP directo:

- `GET /internal/members`: lista los votantes según Raft.
- `POST /internal/members` con `{"id", "address"}`: añade un votante. Responde `200`.
- `DELETE /internal/members/{id}`: quita un votante. Responde `200`.

Solo el líder puede cambiar la membresía. Un follower responde `409` con la cabecera `X-Dispatch-Leader`. Si no hay quórum, `503` con `Retry-After`.

Un certificado de administrador lleva un uso extendido propio (`pki.AdminUsage`). Un certificado de nodo de la misma CA recibe `403`. Sin certificado, `401`. El administrador genera su clave en su equipo con `dispatch-pki admin-req` y solo envía la petición; la CA la firma con `dispatch-pki admin-sign`. La validez es de 180 días. Los OID de `AdminUsage` y `ClientUsage` son de ejemplo: en un despliegue real se sustituyen por uno propio antes de emitir certificados.

### Certificados de cliente

Cada cliente de la API tiene su propio certificado, con el uso extendido `pki.ClientUsage` y validez de un año. Igual que el de administrador, la clave se genera en el equipo del cliente y solo viaja la petición:

```
dispatch-pki client-req  -id app-facturas -out ./clientes      # en el equipo del cliente
dispatch-pki client-sign -ca ./pki -csr ./clientes/app-facturas.csr -out ./clientes/app-facturas.pem
```

Para rotar un certificado de cliente, un solo comando emite el nuevo, lo escribe y revoca el anterior. Se ejecuta en la máquina de la CA, con un certificado de administrador:

```
dispatchctl rotate -target-cert clientes/app-facturas.pem -ca-dir pki/ca
```

El orden es: emitir y escribir el nuevo, y luego revocar el serial del anterior. Si la revocación falla, el nuevo ya está escrito y el anterior sigue válido; el comando indica cómo reintentar con `dispatchctl revoke`. La clave nueva se genera y se queda en esa máquina: hay que entregarla al cliente por un canal seguro.

Quién puede llamar a cada ruta:

| Certificado | `/api/v1` | `/internal/members`, `/internal/certs/revocations` | `/internal/*` de nodo, `/metrics` |
|---|---|---|---|
| Ninguno | `401` | `401` | `401` |
| Nodo (misma CA) | `403` (salvo reenvío legítimo entre nodos) | `403` | acceso |
| Cliente | acceso | `403` | `403` |
| Administrador | acceso | acceso | `403` |
| Revocado | `403` | `403` | `403` |

Un nodo solo entra en `/api/v1` para reenviar una petición de cliente al líder. Para eso debe presentar su certificado de nodo (uso de servidor) y poner en la cabecera `X-Dispatch-Hop` su propio ID. Si la cabecera trae otro ID, `403`: un nodo no puede hacerse pasar por otro. El líder que recibe un reenvío no lo reenvía otra vez.

**Revocar un certificado.** Sirve para administradores y para clientes. Un administrador válido revoca el certificado que haga falta:

```
dispatchctl revoke -target-cert clientes/app-facturas.pem
dispatchctl revoke -serial 490EA06CC1DC638672B33510E423057E
```

El serial se guarda normalizado: mayúsculas, sin ceros a la izquierda y sin los dos puntos de `openssl`. Un serial mal formado responde `400`. La ruta es `POST /internal/certs/revocations` (solo administrador, solo el líder: un follower responde `409` con `X-Dispatch-Leader`). La revocación es un comando de Raft (`RevokeCert`): entra en el snapshot y todos los nodos la aplican igual. Un certificado revocado recibe `403` en la API de clientes y en las rutas de administración.

Un nodo que aún no ha aplicado la revocación puede aceptar el certificado revocado hasta aplicarla. La ventana es la que tarde el nodo en ponerse al día.

**Direcciones HTTP de los miembros.** Cada nodo se anuncia al cluster al arrancar con `PUT /internal/nodes/{id}/http`, usando su propio certificado: el nombre común del certificado debe coincidir con el `{id}` de la ruta, si no responde `403`. El líder propone el comando `RegisterMember`, que guarda la dirección en la FSM y en los snapshots. Un nodo que se une no necesita que nadie edite `-peers` en los demás: los demás aprenden su dirección del log.

`-peers` sigue siendo la semilla de arranque: es por donde el nodo nuevo encuentra al cluster. Los votantes se toman de Raft, así que un miembro quitado deja de contar en el quórum.

El nodo anuncia la dirección de `-advertise` (por defecto, la de `-http`). Debe ser `host:puerto` alcanzable por los demás; `:8443` no sirve.

### Ejecución con Docker

`Dockerfile` construye una imagen mínima (Alpine) con `dispatchd` y `dispatchctl`. Corre como usuario 10001, sin privilegios, con sistema de archivos de solo lectura y sin capacidades de Linux. Los certificados, el keyring y los datos no van en la imagen.

`docker-compose.yml` levanta tres nodos. Antes de arrancar, preparar `secrets/<nodo>/` (fuera de git):

```
secrets/n1/cert.pem     certificado de nodo, con n1 en la SAN (DNS)
secrets/n1/cert.key     su clave, permisos 0600, dueño 10001
secrets/n1/ca.pem       certificado de la CA (nunca ca.key)
secrets/n1/keyring.json keyring de cifrado de blobs, 0600, dueño 10001
```

Lo mismo para `n2` y `n3`. Los certificados de nodo se emiten con `dispatch-pki node ... -dns n1`, en la máquina de la CA.

```
docker compose up -d --build
```

La API de clientes de cada nodo se publica en `127.0.0.1:8443`, `8444` y `8445`. Para una red privada, poner `BIND_ADDR` en `.env` con la IP de esa interfaz. El puerto de Raft (7000) y la comunicación entre nodos quedan solo en la red `cluster` del compose.

Los datos viven en volúmenes con nombre (`n1-data`, etc.). Un `docker compose down` los conserva; `down -v` borra el estado del cluster.

### Versiones e instalación

Una versión es un tag `vX.Y.Z` (con sufijo opcional de pre-release). Para construir los paquetes de una versión:

```
scripts/release.sh v0.1.0      # genera dist/ con un tar.gz por arquitectura y SHA256SUMS
```

`release.sh` no publica nada. Cada paquete trae `dispatchd`, `dispatchctl`, `dispatch-pki`, `dispatch-keys`, `install.sh`, la unidad de systemd y la documentación. `dispatchd -version` y `dispatchctl version` muestran la versión con la que se construyó.

En un equipo Linux con systemd:

```
sudo ./install.sh --version v0.1.0      # o --local ./dist para instalar sin red
```

El instalador verifica el SHA-256 antes de instalar nada, crea el usuario `dispatch` y las carpetas, y deja la unidad `dispatchd@.service`. No crea certificados ni claves: cada nodo recibe los suyos (ver «Ejecución con Docker», la lista de archivos es la misma). Después, `systemctl enable --now dispatchd@<nodo>`, con `/etc/dispatch/<nodo>.env` a partir de `/etc/dispatch/examples/nodo.env.example`.

Actualizar es volver a ejecutar el instalador con la nueva versión y reiniciar los nodos uno a uno, esperando a que cada uno responda antes de seguir.

## 10. Ejecución HTTP

### Transporte compartido

Un único `http.Transport` por proceso, con:

- Máximo de conexiones globales y por host.
- Máximo de conexiones idle y tiempo máximo de permanencia.
- `TLSHandshakeTimeout`, `ResponseHeaderTimeout` e `IdleConnTimeout`.
- Keep-Alive habilitado.

La reutilización depende del destino, del protocolo, de la configuración TLS y del comportamiento del servidor remoto.

### Concurrencia

- Límite global de solicitudes simultáneas por nodo.
- Límite por hostname por nodo, para que un dominio no monopolice los workers.
- Límite de trabajos pendientes y en ejecución.

### Clasificación de errores (D-08)

| Clase | Ejemplos | Acción |
|---|---|---|
| Recuperable | Timeout, error de conexión, HTTP 429, 502, 503, 504 | `RetryJob` si quedan intentos y el método lo permite. |
| Permanente | 4xx distintos de 429, errores de validación | `FailJob`. Un 4xx remoto se guarda como respuesta válida. |
| No reintentable por política | `POST`/`PATCH` sin `retry_unsafe` | `FailJob` tras un error de transporte ambiguo. |
| Interna | Error de Dispatch | Reintento tras backoff, sin consumir el resultado. |

Backoff exponencial con jitter. Tiempo total limitado por `timeout`. Límite de tamaño de respuesta.

## 11. Seguridad

Dispatch no gestiona usuarios, pero debe proteger su propia superficie de ejecución, que es un proxy saliente.

### Destinos

- Solo `http` y `https`.
- Validación de la IP efectiva en el momento de conectar, mediante `Control` del `net.Dialer`.
- Bloqueados por defecto: loopback, redes privadas, link-local, metadata cloud (`169.254.169.254` y equivalentes).
- Cada redirección se valida con las mismas reglas. Límite de número de redirecciones.
- No se permite convertirse en proxy abierto hacia la infraestructura interna.

### Límites

- Tamaño máximo de petición y de respuesta.
- Tiempo máximo de ejecución por intento.
- Límite de trabajos pendientes para evitar agotamiento de recursos. Implementado: `CreateJob` lleva el límite y la FSM lo aplica en todos los nodos por igual. Al alcanzarlo, `POST /api/v1/requests` responde `503` con `Retry-After: 1`. Una replay de `Idempotency-Key` sigue devolviendo el trabajo existente. El blob de una petición rechazada queda huérfano y lo recoge el GC tras la gracia. Por defecto, 10 000 (`-max-pending`).

### Datos sensibles

- Headers de autorización y cookies no se escriben en logs ni métricas.
- Redacción de secretos en logs y en la respuesta de consulta de metadatos.
- Las métricas no usan cuerpos HTTP ni URLs completas como etiquetas.

### Cifrado en tránsito (siempre)

No hay modo en claro. `dispatchd` no arranca sin certificados.

- **Raft**: mTLS con TLS 1.3. Cada conexión, en los dos sentidos, presenta un certificado de la CA del cluster. Un nodo ajeno no puede unirse ni recibir tráfico de raft (`TestForeignCertificateCannotJoin`).
- **Endpoints internos** (`/internal/blobs`, `/internal/keyring`, `/internal/status`): exigen certificado de nodo verificado por la CA. Sin él responden `401` (`TestInternalRoutesRequireNodeCertificate`). El reenvío entre nodos y la replicación de blobs usan el mismo mTLS.
- **API de clientes** (`/api/v1`): exige certificado de cliente o de administrador, verificado contra la CA y no revocado (`TestPublicAPIRequiresClientCertificate`, `TestRevokedClientLosesAccessEverywhere`). Un nodo solo entra para reenviar, y solo con su propio ID en la cabecera de salto (`TestNodeCannotImpersonateAnotherNodeOnForward`). La autenticación es por certificado: no hay tokens ni claves de API. Un certificado de cliente filtrado se revoca con `dispatchctl revoke`; la ventana sobre nodos atrasados es la descrita en la sección 9.

Certificados: `dispatch-pki` genera una CA y un certificado por nodo, con IP y nombre en la SAN. La clave de la CA (`ca.key`) debe guardarse fuera de los nodos: quien la tenga puede emitir certificados de nodo.

### Cluster

- Autorización de operaciones internas más allá del certificado de nodo: pendiente, salvo la membresía, que exige certificado de administrador.
- Identificadores estables de nodos.
- Procedimiento seguro de recuperación: no se puede promover un nodo aislado a líder sin un procedimiento de reconfiguración.
### Cifrado de blobs en reposo (D-e)

Todos los blobs (peticiones y resultados) se guardan cifrados con **AES-256-GCM**. Formato: `id de clave (4 bytes) || nonce || texto cifrado`. El SHA-256 del contenido en claro es el dato asociado, así que un blob copiado bajo otro nombre no se abre. Tras descifrar se vuelve a comprobar el SHA-256.

El cifrado no tiene modo en claro: sin keyring, `dispatchd` no arranca.

**Keyring.** Un fichero JSON con varias claves y una activa. Cada blob lleva el ID de su clave, así que rotar no obliga a re-cifrar de golpe. Permisos `0600`; si el fichero es accesible por el grupo o por otros, el arranque falla. Está fuera del directorio de datos.

- **Creación inicial**: al formar un cluster nuevo (`-bootstrap` sobre un directorio vacío, sin peer que entregue un keyring), el nodo genera la clave inicial. No hay blobs que reenvolver.
- **Pérdida del fichero**: el nodo pide el keyring a sus peers por mTLS (`GET /internal/keyring`) y lo guarda. Si ningún peer responde en 15 s, **falla con error**. Nunca genera una clave nueva por su cuenta salvo en el bootstrap.
- **Rotación**: `dispatch-keys rotate -file keyring.json` añade una clave y la marca como activa. Las anteriores siguen sirviendo para leer. Al arrancar, cada nodo incorpora las claves nuevas de un peer. Un merge rechaza una clave conocida con bytes distintos: nunca sustituye una clave.

**Límites que quedan:**

- **Retirar una clave**: cada blob lleva el ID de la clave con la que se cifró, y las claves anteriores se conservan en el keyring. Así que la rotación no afecta a los blobs antiguos. Una clave solo puede retirarse cuando ningún blob la usa. Hoy no hay comando que lo compruebe ni que reencripte: la reenvoltura queda como trabajo futuro, para cuando haga falta eliminar una clave.
- **Rotación en caliente**: un nodo en marcha no recibe claves nuevas hasta reiniciar.
- **Pérdida total del keyring**: si ningún nodo conserva la clave, los blobs son irrecuperables y los trabajos pendientes no se pueden ejecutar. Hay que guardar una copia del keyring fuera del cluster.
- **Revocación de administradores**: la comprobación se hace en el estado local. Un nodo atrasado puede aceptar un certificado revocado hasta aplicar la revocación (ver sección 9).
- **Compromiso de la CA**: quien tenga `ca.key` puede emitir certificados de nodo y pedir el keyring. Por eso la CA debe estar fuera de los nodos.
- **Durante la ejecución** el contenido está en claro en memoria. El cifrado en memoria queda para más adelante, por decisión del responsable del proyecto. Pendiente, detallado abajo.

### Cifrado en memoria: funcionalidad futura

Estado: no implementado y **no es posible desarrollarlo por ahora**. Depende de hardware y de una plataforma de despliegue que aún no existen en el entorno de desarrollo. Queda como funcionalidad futura. Lo que sigue es una lista de trabajo para cuando haya plataforma, sin verificar.

**Hardware, según la plataforma de despliegue (no disponible en el equipo de desarrollo):**

- Intel TME / MKTME: cifra toda la RAM. Requiere CPU Xeon con soporte. No disponible en el i7-11800H (sin flags `tme` ni `mktme`).
- Intel TDX o AMD SEV-SNP (VM confidencial): protege la memoria frente al hipervisor y al host. Requiere nube o servidor con soporte. No disponible: no hay hipervisor ni `/dev/tdx*`.
- Intel SGX: enclaves para claves. No disponible: sin flag `sgx` ni `/dev/sgx*`.
- Decisión pendiente: qué plataforma de despliegue se usará (servidores propios o nube). Determina cuál de estas tecnologías aplica.

**Software (pendiente de implementar y probar):**

- Guardar las claves del keyring en `memfd_secret`, o en memoria bloqueada con `mlock`. En el equipo de desarrollo el kernel tiene `CONFIG_SECRETMEM=y`, pero la llamada `memfd_secret` devolvió `EINVAL` en la prueba. Causa sin investigar: puede ser un parámetro de arranque o una restricción del kernel.
- Límite de memoria bloqueada (`RLIMIT_MEMLOCK`) para el servicio. Aquí es de 8 MB.
- Desactivar volcados de memoria en `dispatchd`: `RLIMIT_CORE=0` y `PR_SET_DUMPABLE=0`. En este equipo `core_pattern` envía los volcados a `apport`.
- Swap: `/swap.img` está en la raíz ext4 sin cifrar. Opciones: swap cifrado con clave aleatoria por arranque, o sin swap en producción.
- Disco: ninguna partición está en dm-crypt. Los blobs ya van cifrados, pero `raft.db` y los snapshots no. Valorar LUKS para el directorio de datos.
- Buffers de clave: ponerlos a cero al cerrar. En Go es imperfecto: el heap puede conservar copias, y el objeto AEAD guarda su propio horario de claves. Limitación conocida.
- `yama/ptrace_scope=1` limita la lectura de memoria a procesos hijos. Ayuda, pero no protege frente a root.
- **Log de Raft**: solo contiene referencias por SHA-256, no cabeceras ni cuerpos.

### Despliegue seguro

```sh
# 1. CA del cluster (una vez, fuera de los nodos). ca.key es secreta.
dispatch-pki ca -out ./pki

# 2. Certificado por nodo, con la IP que usarán los peers.
dispatch-pki node -ca ./pki -id n1 -ip 10.0.0.1 -out ./pki

# 3. Keyring de cifrado (una vez, solo en el primer nodo del bootstrap).
dispatch-keys init -file ./n1-keyring.json

# 4. Arranque. Los demás nodos pueden no tener keyring: lo piden a n1 al arrancar.
dispatchd -id n1 -data ./data/n1 -raft 10.0.0.1:7001 -http 10.0.0.1:8001 \
  -peers "n1=10.0.0.1:7001@10.0.0.1:8001,n2=...,n3=..." -bootstrap \
  -cert ./pki/n1.pem -cert-key ./pki/n1.key -ca ./pki/ca.pem \
  -key-file ./n1-keyring.json
```

Los nodos `n2` y `n3` arrancan con `-cert`, `-cert-key`, `-ca` y su propio `-key-file`, sin `-bootstrap`. Si su `-key-file` no existe, lo piden a los peers.

## 12. Configuración por defecto

Valores iniciales propuestos. Todos son configurables.

| Parámetro | Valor | Origen |
|---|---|---|
| Tamaño máximo del cuerpo de petición | 1 MiB | D-06 |
| Periodo de gracia de blobs huérfanos | 1 h | D-06 |
| Retención de claves de idempotencia | 24 h | D-07 |
| Duración del lease | 30 s | Propuesta |
| `timeout` por intento | 30 s | Ejemplo de API |
| `max_retries` por defecto | 3 | Ejemplo de API |
| Backoff base / máximo | 1 s / 5 min | Propuesta |
| Tamaño máximo de respuesta | 10 MiB | Propuesta |
| Redirecciones máximas | 5 | Propuesta |

## 13. Observabilidad

### Métricas

- `dispatch_requests_received_total`
- `dispatch_requests_completed_total`
- `dispatch_requests_failed_total`
- `dispatch_requests_retried_total`
- `dispatch_requests_pending`
- `dispatch_requests_processing`
- `dispatch_http_request_duration_seconds`
- `dispatch_http_response_size_bytes`
- `dispatch_active_workers`
- `dispatch_active_connections`
- `dispatch_queue_latency_seconds` (tiempo entre `AvailableAt` y `ClaimJob`)
- `dispatch_raft_is_leader`, `dispatch_raft_commit_latency_seconds`
- `dispatch_blob_storage_bytes`

Las métricas no usan IDs de trabajo, URLs ni cuerpos como etiquetas.

### Logs

Estructurados. Cada línea incluye el ID del trabajo, el número de intento, la generación y el nodo. Permiten reconstruir los intentos de un trabajo.

## 14. Estructura del repositorio

```text
.
├── README.md
├── go.mod
├── cmd/
│   ├── dispatchd/
│   │   └── main.go          # proceso de un nodo: flags, transporte raft mTLS, API HTTPS, keyring y worker
│   ├── dispatch-pki/
│   │   └── main.go          # CA del cluster y certificados de nodo
│   └── dispatch-keys/
│       └── main.go          # keyring de cifrado de blobs: init y rotate
├── bench/
│   └── storage/             # módulo Go separado: evaluación de bbolt frente a Pebble (Fase 2)
└── internal/
    ├── fsm/                 # Fases 1 y 2
    │   ├── types.go         # Job, Lease, Attempt, PayloadRef, Status, Outcome
    │   ├── command.go       # comandos de la FSM (incluidos PurgeKeys y FailJob con resultado)
    │   ├── fsm.go           # State, Apply, CheckInvariants
    │   └── snapshot.go      # codificación determinista del estado
    ├── pki/                 # CA del cluster y certificados de nodo (mTLS)
    │   └── pki.go           # NewAuthority, Issue, ServerTLS, PeerTLS, LoadPool
    ├── storage/             # Fase 2 y cifrado en reposo (D-e)
    │   ├── storage.go       # Dir: logs, snapshots y blobs de un nodo
    │   ├── logs.go          # raft.LogStore y StableStore sobre bbolt, con CRC32C por registro
    │   ├── blobs.go         # payloads direccionados por SHA-256, cifrados, escritura atómica con fsync
    │   └── seal.go          # keyring con IDs de clave, AES-256-GCM, rotación y merge
    ├── requests/            # Fase 4: validación, canonicalización y decodificación de peticiones
    │   └── spec.go          # Parse, Decode, huella canónica, Idempotency-Key, UUIDv7
    ├── cluster/             # Fases 3 y 4
    │   ├── machine.go       # adaptador raft.FSM sobre fsm.State
    │   ├── codec.go         # codificación de comandos en el log
    │   ├── node.go          # Open, Propose, mantenimiento (leases, purga, GC), Close
    │   ├── worker.go        # reclamo con admisión por host, renovación de leases y registro del resultado
    │   ├── backoff.go       # backoff exponencial con full jitter
    │   ├── tlslayer.go      # transporte raft sobre mTLS
    │   ├── fetch.go         # descarga de blobs y de keyring entre peers por mTLS
    │   └── http.go          # API /api/v1/requests (HTTPS) y endpoints internos con certificado de nodo
    └── execution/           # Fase 5: ejecución HTTP
        ├── policy.go        # validación SSRF de IPs efectivas (D-11)
        ├── transport.go     # http.Transport compartido, sin proxy del entorno
        ├── executor.go      # ejecución de una petición y clasificación D-08
        └── gate.go          # límite de ejecuciones por host
```

Los tests están junto al código que prueban (`*_test.go`). Las pruebas de procesos (`process_test.go`) compilan `cmd/dispatchd` y lanzan tres procesos reales.

## 15. Roadmap detallado

Cada fase tiene criterios de aceptación. Una fase no se da por cerrada hasta cumplirlos.

### Fase 0 — Decisiones y documentación ✅

- [x] Fijar arquitectura: cluster Raft de tres nodos, sin dependencias externas.
- [x] Registrar decisiones D-01 a D-11.
- [x] Unificar la documentación en este README.

**Criterio:** cada decisión tiene estado y motivo, y no hay contradicciones entre secciones.

### Fase 1 — Modelo de trabajos y FSM ✅ (revisada)

- [x] Tipos `Job`, `Lease`, `Attempt`, `PayloadRef`, `Status`, `Outcome`.
- [x] Comandos `CreateJob`, `ClaimJob`, `RenewLease`, `ExpireLease`, `CompleteJob`, `RetryJob`, `FailJob`, `CancelJob`.
- [x] Validación de transiciones según la sección 6.
- [x] Fencing por generación.
- [x] Idempotencia con huella: replay idéntico no crea nada; huella distinta → `ErrIdempotencyConflict`.
- [x] Backoff al expirar un lease: `ExpireLease` lleva `AvailableAt`.
- [x] Validación de códigos HTTP: 100–599 en `CompleteJob`; 0 (error de transporte) admitido en `RetryJob` y `FailJob`.
- [x] Lecturas con copia profunda: modificar una copia no altera la FSM.
- [x] Invariantes verificables con `CheckInvariants()`, comprobadas tras cada comando.
- [x] Tests: transiciones, carreras entre claim/expiración/finalización, estados terminales, rechazos sin cambio de estado, determinismo entre réplicas, detección de corrupción y secuencias aleatorias con semilla fija (20 semillas × 2000 comandos, comprobando invariantes y réplica idéntica).

**Criterio cumplido:** `go test -race ./...` pasa; cada comando rechazado deja el estado intacto; las invariantes se mantienen en todas las secuencias de prueba; dos réplicas que aplican el mismo log quedan idénticas.

**Resuelto después de esta fase:** la purga de claves de idempotencia tras 24 h se implementó en la Fase 4 con el comando `PurgeKeys`. La serialización de la FSM se implementó en la Fase 2.

### Fase 2 — Almacenamiento local, snapshots y recuperación

- [x] Evaluar backends embebidos (BoltDB/bbolt y alternativas como Pebble) con una prueba comparativa: escritura con `fsync`, lectura, tamaño en disco y recuperación tras corte. Resultados abajo; código en `bench/storage/`.
- [x] Implementar `raft.LogStore` y `raft.StableStore` sobre bbolt. `internal/storage/logs.go` envuelve `raft-boltdb/v2`.
- [x] Serializar y deserializar el estado de la FSM para snapshots. `EncodeSnapshot` / `DecodeSnapshot` / `Restore` en `internal/fsm/snapshot.go`: JSON con orden determinista y versión de formato.
- [x] Adaptar `Snapshot` y `Restore` a la interfaz `raft.FSM`. `cluster.Machine` implementa `Apply(*raft.Log)`, `Snapshot` y `Restore` sobre el estado de la FSM.
- [x] Persistir términos y votos. Van por el `StableStore` de bbolt y se comprueba que sobreviven a reabrir.
- [x] Detectar corrupción: CRC32C por registro del log (`Logs.GetLog` devuelve `ErrCorruptLog`), CRC64 por snapshot (verificado por el `FileSnapshotStore` de raft, con prueba de corrupción) y comprobación de invariantes al decodificar.
- [x] Compactación del log: `DeleteRange` probado. El disparo automático lo gestiona raft (`SnapshotThreshold`, `TrailingLogs`), con una prueba en `cluster_test.go`.

#### Resultados de la evaluación de backends

Código en `bench/storage/` (módulo Go separado). Equipo: Intel i7-11800H (16 hilos), 61 GB RAM, NVMe de consumo, ext4, Linux 7.0. Versiones: bbolt v1.5.0, Pebble v1.1.5. Single-node, sin red ni Raft.

**Escenario**: 100 000 trabajos de 1 KB de metadatos, sin payloads. Por trabajo: crear (2 mutaciones), reclamar (1 lectura + 3 mutaciones), renovar (1), finalizar (3), 2 consultas de estado y 1 de resultado cada 5 trabajos. Un índice de pendientes y uno de activos en ambos motores. Cada operación lógica es atómica y confirma con `fsync`. Se ejecutan 100 workers repartidos en concurrencia 1, 8, 32 y 100, en dos modalidades: escritura individual, y agrupación de hasta 100 operaciones por commit.

**Rendimiento y latencia** (jobs completos por segundo; p99 en ms):

| Concurrencia | bbolt individual | bbolt batch 100 | Pebble individual | Pebble batch 100 |
|---:|---:|---:|---:|---:|
| Jobs/s, c=1 | 8 146 | 7 484 | 10 783 | 10 932 |
| Jobs/s, c=8 | 8 446 | 17 204 | 13 357 | 13 061 |
| Jobs/s, c=32 | 7 937 | 37 763 | 13 146 | 12 651 |
| Jobs/s, c=100 | 7 345 | **51 357** | 12 653 | 12 751 |
| p99 reclamar, c=1 | 0,149 | 0,149 | **0,077** | **0,074** |
| p99 reclamar, c=8 | 1,297 | **0,434** | 0,929 | 0,907 |
| p99 reclamar, c=100 | 5,939 | **1,113** | 8,800 | 8,757 |
| p99 consulta de estado, c=100 | **0,011** | 0,214 | 8,761 | 8,777 |
| CPU (núcleos), c=100 | 1,77 | 3,17 | 4,34 | 4,38 |

**Otras métricas:**

| Métrica | bbolt | Pebble |
|---|---|---|
| Crear, c=1 (ops/s) | 32 324 | 192 894 |
| Reabrir con 100 000 pendientes | 0,05–0,13 ms | 2,8–9,9 ms |
| Recorrer los 100 000 pendientes y leer cada trabajo | 110–134 ms | 280–392 ms |
| Reabrir con 100 000 completados | 0,05–0,08 ms | 4–8 ms |
| RAM, RSS máximo | 249–263 MB¹ | 90–104 MB |
| Disco con datos no comprimibles | 2,18 KB/trabajo | 1,84 KB/trabajo² |
| Compactaciones (c=100, individual) | — | 25; deuda 16 MB al final |
| Integridad, 16 de 16 ejecuciones | ok | ok |

¹ bbolt mapea el fichero en memoria y sus páginas cuentan en el RSS.
² Pebble aún tenía deuda de compactación al terminar.

**Lectura de los resultados:**

- Escritura individual: Pebble es mucho más rápido con un solo escritor (6 veces más creaciones por segundo que bbolt con c=1). Con concurrencia, Pebble agrupa los commits de forma nativa, pero su rendimiento se queda en ~13 000 jobs/s y su latencia de lectura y reclamo sube a varios milisegundos con c≥32.
- Agrupación: bbolt escala con la concurrencia cuando agrupa operaciones, hasta 51 000 jobs/s con c=100 y p99 de reclamo ~1 ms. Con c=1 no hay nada que agrupar y el rendimiento es el mismo que sin agrupar.
- El agrupador de Pebble casi nunca agrupa (tamaño medio de lote 1,0–1,1), porque el commit es más rápido que la cola se llena. Pebble en modo batch pierde su agrupación nativa y no gana nada a cambio: por eso sus dos modalidades son casi iguales.
- Lecturas: bbolt responde en microsegundos y no compite con las escrituras. Con Pebble, la latencia de consulta de estado sube con la concurrencia de escritura hasta ~9 ms de p99 con c=100. No he identificado la causa; no lo atribuyo a nada concreto.
- Recuperación: bbolt reabre casi al instante y recorre los pendientes unas tres veces más rápido. Pebble reabre en milisegundos y recorre más lento.
- Recursos: Pebble usa unos 150 MB menos de RAM. En disco, con datos no comprimibles, la diferencia es pequeña (1,84 frente a 2,18 KB por trabajo).

**Limitaciones de la medición:**

- El `fsync` es casi gratuito en este disco: `dd oflag=dsync` escribe 1 KB en ~1 µs. Por eso bbolt individual no nota la diferencia con y sin `fsync`. Con un disco de 1 a 10 ms por `fsync`, las cifras de escritura durable cambiarían mucho. Hay que repetir la prueba en el hardware de producción.
- Compresión: con el relleno determinista, Pebble comprimía casi todo (274 bytes por trabajo). Esa cifra no es representativa. Las cifras de disco válidas son las de datos no comprimibles (`-random`). Los metadatos reales (JSON con IDs y fechas) tendrán una compresión intermedia.
- IOPS: se miden las llamadas de E/S del proceso (`/proc/self/io`), no las operaciones del dispositivo. Los contadores del dispositivo no reflejan bien los `fsync` aquí. Los MB escritos al almacenamiento salen 0 y no son fiables; no los uso.
- Caché de Pebble: usa la configuración por defecto (8 MB). El contador de tamaño de caché aparece a 0 al final de la carga, y no he investigado por qué.
- Modalidades no simétricas: en individual, cada motor usa su propia concurrencia (bbolt serializa a sus escritores; Pebble agrupa). En batch, el agrupador es el mismo para ambos, y es un único escritor secuencial. Por eso la comparación entre modalidades es informativa, pero no equivalente entre motores.
- Single-node, sin red ni Raft. En el cluster, cada commit tendrá además la latencia de replicación.
- **No ejecutada**: la prueba de resistencia prolongada (1 000 000 de trabajos, varias horas, medición de crecimiento). Requiere un modo de ciclos continuos que todavía no existe en `bench/storage`.

**Decisión: bbolt**, elegida por el responsable del proyecto tras la auditoría. La auditoría de la metodología (sección siguiente) encontró que la comparación de modalidades batch no es justa: el tamaño de lote real era de 50 en bbolt y de 1 en Pebble, y la configuración de caché de Pebble estaba por debajo de los datos. Las cifras de Pebble quedan como referencia. Las pruebas de batch con el plan corregido siguen pendientes: si contradicen esta decisión, se revisará.

**Auditoría de la metodología (pendiente de corrección):**

- *Batch 100 no agrupa 100 operaciones.* El agrupador toma lo que haya en cola y no espera a llenar el lote. Tamaño medio real: bbolt 1,0 / 3,4 / 15,8 / 50,0 para c=1 / 8 / 32 / 100; Pebble, 1,0–1,1 en todas.
- *Pebble en modo batch pierde su agrupación nativa.* Un único goroutine hace todos los commits. Por eso sus dos modalidades son casi iguales y la comparación batch frente a individual no es válida para Pebble.
- *Las latencias de batch incluyen la espera en cola, las individuales no.* En individual, bbolt además espera el lock de escritor (serializa a sus escritores). Las cifras no son directamente comparables.
- *"Reclamar" es una operación compuesta* (lectura + escritura). Su p50 coincide con el de la consulta de estado: la lectura domina.
- *Durabilidad*: ambos confirman solo tras el `fsync`. Verificado con `strace`: bbolt hace 2 `fdatasync` por commit. Pebble comparte un `fsync` del WAL entre varios batches concurrentes (0,4 por operación en individual), y además sincroniza en los flush y compactaciones.
- *Caché de Pebble*: la configuración por defecto es de 8 MB para ~100 MB de datos. Casi todas las lecturas fallan en caché y compiten por los locks de sus shards. Con 512 MB, la mediana de lectura baja de 5,1 ms a 0,048 ms, y el p99 de 16 ms a 4,4 ms.
- *Lectura de bbolt bajo escritura*: cada transacción de lectura toma `metalock`, un mutex global, al abrirse y al cerrarse. Con 100 lectores concurrentes, el p99 llega a ~9 ms incluso con escritores activos. No es un problema de remapeo: se descartó con un mapa preasignado.
- *IOPS* son llamadas de E/S del proceso, no del dispositivo, y el MB escrito sale 0. No son métricas válidas.
- *La recuperación tras SIGKILL* comprueba que cada `ack` sigue presente, pero no que cada operación lógica esté completa o ausente.



**Criterio:** un snapshot restaurado produce un estado idéntico al original (comparación profunda). Un corte de energía simulado no pierde comandos confirmados. Un archivo corrupto se detecta y no se carga en silencio.

### Fase 3 — Prototipo Raft de tres nodos

- [x] Integrar `hashicorp/raft` con transporte entre procesos. `cmd/dispatchd` es un proceso por nodo con transporte TCP. `TestProcessesFormClusterForwardAndSurviveCrashes` compila el binario y ejecuta tres procesos reales, con caídas por SIGKILL. Los cortes de red controlados se prueban en memoria, porque en procesos no hay forma portable de cortar enlaces.
- [x] Reenvío de operaciones al líder desde followers (D-02). La API de `internal/cluster/http.go` reenvía una vez por HTTP al líder conocido, con una cabecera de salto que evita bucles. Cubierto por la prueba de procesos.
- [x] Respuesta `503` cuando no hay quórum o líder. La API responde `503` con `ErrUnavailable` y cuando no hay líder al que reenviar. La prueba de procesos comprueba que, con dos nodos caídos, la escritura responde `503` y el superviviente no cambia su estado.
- [x] Arranque, unión de nodos y bootstrap. `Bootstrap` y `AddVoter`, probados con un cluster que crece de uno a tres votantes.
- [x] Pruebas de fallo: caída del líder, caída de followers, pérdida de quórum, reinicio de nodos (recuperan desde disco), partición de red y sincronización de un nodo atrasado mediante snapshot (se verifica que se restaura un snapshot).

**Propagación del commit.** En `hashicorp/raft` v1.8 el líder solo notifica a los replicadores cuando añade entradas, según la lectura del código, y los heartbeats no llevarían el `commit_index`. Por eso `Node` añade un barrier tras cada escritura confirmada. El barrier no tiene efecto en la FSM.

**Experimento de atraso** (`DISPATCH_LAG=300 go test -run TestFollowerLagExperiment ./internal/cluster/`). Cada iteración crea un trabajo y comprueba que los dos followers lo aplican en 500 ms. Resultados con 300 iteraciones por modo:

| Transporte | Barrier | Iteraciones con follower atrasado | Peor retardo |
|---|---|---|---|
| Memoria | sí | 0 | 2,9 ms |
| Memoria | no | 0 | 12,4 ms |
| TCP | sí | 0 | 3,0 ms |
| TCP | no | 0 | 12,7 ms |

El atraso **no se reproduce** ni con transporte en memoria ni con TCP real. Por tanto, la necesidad del barrier no está demostrada. Se mantiene como medida de seguridad, con el coste de una entrada extra por escritura confirmada. El atraso visto en la prueba de procesos de la Fase 3 no se ha vuelto a reproducir.

**Criterio:** con un nodo caído el cluster sigue aceptando escrituras. Con dos caídos responde `503` y no confirma ninguna escritura. Tras recuperarse, los tres nodos tienen el mismo estado. Las pruebas de partición se ejecutan en un transporte que permita cortar enlaces de forma controlada.

### Fase 4 — Integración de trabajos

- [x] Endpoint `POST /api/v1/requests` con validación. `requests.Parse` rechaza campos desconocidos, métodos y esquemas no permitidos, cabeceras prohibidas y cuerpos grandes (`413`). Cubierto por `TestCreateRequestValidationErrors`.
- [x] Protocolo de payloads (sección 7): escritura local con fsync, replicación a mayoría vía `PUT /internal/blobs/{sha}` y verificación de checksum. El `202` sale solo después de confirmar `CreateJob`. Cubierto por `TestCreateRequestReturns202AndReplicatesPayload` y `TestNoQuorumReturns503AndOrphanBlobIsCollected`.
- [x] `CreateJob` con ID generado por el receptor (UUIDv7, `requests.NewID`).
- [x] `Idempotency-Key` con replay (`200`) y conflicto (`409`), y purga de claves a las 24 h mediante el comando `PurgeKeys`, que el líder propone periódicamente.
- [x] Bucle de reclamación: `ClaimJob` con generación, `RenewLease` cada tercio del lease y `ExpireLease` de leases vencidos con backoff calculado en el proponente. Cubierto por `TestEachJobIsClaimedOnceAndCompletes` y `TestAbandonedJobIsReclaimedAfterLeaseExpiry`.
- [x] Endpoints de estado (`GET /api/v1/requests/{id}`), resultado (`.../result`) y cancelación (`POST .../cancel`).
- [x] Huella canónica de la petición (método, URL, cabeceras, cuerpo y opciones) para `CreateJob`. Independiente del orden y la capitalización de cabeceras.
- [x] Cálculo del backoff de `RetryJob` y `ExpireLease` en el proponente, con full jitter. Cubierto por `TestBackoffStaysWithinBoundsAndGrows`.
- [x] Recolección de blobs huérfanos tras el periodo de gracia (1 h por defecto), solo los que no referencia ningún trabajo.

**Límites reconocidos (se cierran en la Fase 5 o después):**

- **La ejecución HTTP llegó en la Fase 5**, pero los workers del cluster se inyectan con un `Executor`; las pruebas de la Fase 4 usan ejecutores falsos.
- **Solo el líder ejecuta (decisión D-a, confirmada).** Un worker de un follower recibe `ErrNotLeader` y no ejecuta nada. Tras una caída del líder no se ejecuta nada hasta que se elige otro. Repartir la ejecución entre followers exige reenviar los comandos de los workers; es un cambio grande que no se justifica mientras el volumen esté por debajo de lo que un líder puede ejecutar.
- **Los resultados no se replican por el protocolo de peers.** `GET .../result` responde `503` si el blob del resultado no está en el nodo que atiende la petición. Falta el fetch de blobs desde peers.
- **Los blobs solo se replican al escribir la petición.** Los blobs de resultado se guardan en el nodo que ejecutó el trabajo.

**Criterio:** un trabajo nunca es reclamado por dos workers con la misma generación: `TestEachJobIsClaimedOnceAndCompletes` comprueba que cada trabajo tiene un único intento de generación 1 con tres workers activos. Un `202` corresponde a un trabajo que sobrevive a la caída del nodo receptor: `TestProcessesFormClusterForwardAndSurviveCrashes` mata con SIGKILL al líder tras confirmar el `202` y comprueba que el trabajo existe en los supervivientes. Una escritura sin quórum no deja trabajos sin referencia tras la limpieza: `TestNoQuorumReturns503AndOrphanBlobIsCollected`.

### Fase 5 — Ejecución HTTP

- [x] Worker pool con límites globales y por host por nodo. `Slots` limita las ejecuciones simultáneas del nodo (D-09). `execution.HostGate` limita las del mismo hostname y se consulta antes de reclamar, así que un host saturado no retiene plazas globales ni bloquea a los demás. Cubierto por `TestHostGateLimitsPerHostWithoutBlockingOthers` y `TestAdmitterDefersJobsWithoutBlockingOthers`.
- [x] `http.Transport` compartido con la configuración de la sección 10: límites por host, conexiones idle, `TLSHandshakeTimeout`, `ResponseHeaderTimeout`, `IdleConnTimeout` y keep-alive. Sin proxy del entorno, para que cada conexión pase por la validación.
- [x] Validación SSRF en `Control` del `net.Dialer` y en cada redirección (D-11). Contra el cambio de DNS (*DNS rebinding*), la IP se valida en el momento de conectar, no antes: un servidor DNS de prueba responde primero una IP inalcanzable y después `127.0.0.1`; el segundo intento se bloquea y el servidor interno no recibe nada. Una respuesta con varias IP también valida cada una. Un mutante que quita la validación hace fallar estas pruebas. Se valida la IP efectiva de cada conexión. Bloquea loopback, privadas, CGNAT, link-local (metadata cloud), multicast, reservadas y NAT64 hacia IPv4 privada. Cubierto por `TestPolicyBlocksNonPublicAddresses`, `TestRedirectsAreFollowedAndRevalidated`, `TestPrivateDestinationIsBlockedWithoutConnecting` (también con `localhost`), `TestDNSRebindingIsBlockedAtConnectTime` y `TestEveryResolvedAddressIsChecked`.
- [x] Límites de tamaño de respuesta (1 MiB por defecto; se lee un byte más para detectar el exceso) y de tiempo por intento (30 s por defecto). Cubierto por `TestOversizedResponseIsBoundedAndFails` y `TestAttemptTimeoutIsRecoverableForIdempotentMethods`.
- [x] Clasificación de errores y reintentos con backoff exponencial y jitter (D-08). Ver la tabla de la sección 10. Cubierto por `TestStatusClassification` y `TestTransportErrorRetriesOnlyIdempotentMethods`.
- [x] Guardado de resultados como payloads. El cuerpo de un 2xx se guarda como resultado. El de un fallo definitivo con respuesta del destino (p. ej. un 404) también.
- [x] `RetryJob` y `FailJob` según la clasificación. `FailJob` lleva ahora la respuesta remota opcional (`Result`). Un error interno al guardar el resultado se reintenta sin consumirlo.

**Decisiones tomadas en esta fase:**

- **Métodos reintentables.** GET, HEAD, PUT, DELETE y OPTIONS son idempotentes según RFC 9110 y se reintentan. POST y PATCH solo con `retry_unsafe`. La regla vale también para los 503 recibidos, no solo para los errores de transporte: un 503 a un POST no prueba que no se ejecutó.
- **Códigos recuperables:** 408, 429, 500, 502, 503 y 504. El resto de 4xx, 501, 505 y demás 5xx son definitivos. El 500 se trata como recuperable porque suele ser un fallo transitorio; si no lo es, se agotan los intentos.
- **Mensajes de error sin datos internos.** Los errores guardados en el trabajo no incluyen la URL ni la IP del destino, porque el trabajo es visible por API.

**Límites reconocidos:**

- **Blobs de petición ausentes.** Si el nodo que ejecuta no tiene el payload (p. ej. estaba caído al replicarlo), lo pide a los peers con `FetchBlob`, verifica el checksum y lo guarda. Si ningún peer lo tiene, el intento es recuperable. Cubierto por `TestLeaderWithoutRequestBlobFetchesFromPeer`.
- **Resultados desde cualquier nodo (decisión D-b: fetch bajo demanda).** `GET .../result` en un nodo que no tiene el resultado lo pide a los peers, lo verifica y lo guarda. El resultado no se replica a una mayoría. Si ningún peer lo tiene (p. ej. el nodo que lo guardó está caído), responde `503`. Cubierto por `TestResultIsFetchedFromNodeThatHoldsIt`.
- **Failover con ejecución HTTP real.** `TestFailoverWithRealHTTPExecution` levanta tres nodos con transporte en memoria, hace caer al líder (con `Abort`, una caída abrupta) mientras la petición está en curso y comprueba que un superviviente completa el trabajo tras la expiración del lease, con generación nueva y dos intentos en el historial. El destino recibe dos peticiones (at-least-once, D-08). Una prueba mutante que quita la expiración de leases hace fallar esta prueba. Los puntos de caída cubiertos son: tras el reclamo y antes de la petición (`TestCrashAfterClaimBeforeRequest`), y tras la respuesta del destino y antes de confirmar (`TestCrashAfterResponseBeforeCommit`). En este último, el destino recibe la petición dos veces, que es el coste de at-least-once (D-08). No cubre particiones de red ni caídas de procesos reales (`SIGKILL`) con ejecución HTTP: `dispatchd` no permite destinos de loopback por diseño, y una prueba con procesos reales necesitaría un destino accesible.
- **Cabeceras sensibles cifradas en reposo (decisión D-e, confirmada).** Todos los blobs (peticiones y resultados) se guardan cifrados con AES-256-GCM. Ver la sección 11.

**Criterio:** ninguna petición llega a loopback, redes privadas ni metadata cloud, incluidas las que llegan por redirección. Un `POST` con timeout no se reintenta salvo `retry_unsafe` (`TestPostTimeoutIsNotRetriedWithoutRetryUnsafe`). Un servidor que responde sin parar no agota la memoria: la lectura se corta en 1 MiB. Pruebas: `internal/execution`, más `TestEndToEndHTTPJobs` con un nodo Raft real.

### Fase 6 — Operación del cluster

- [x] Métricas Prometheus de la sección 13, en `GET /metrics` con certificado de nodo. Contadores locales al nodo desde su arranque; gauges de estado calculados en cada consulta. Etiquetas fijas: la ruta es la plantilla del mux, nunca la URL real ni un ID. Cubierto por `TestMetricsReflectAcceptedJobsAndStayLowCardinality` y `TestMetricsAndLogsFollowTheJob`.
- [x] Logs estructurados (JSON con `log/slog`). Cada línea de ciclo de vida lleva `job_id`, `attempt`, `generation` y `node`: `trabajo completado`, `trabajo fallido`, `reintento programado`, `lease perdido`. Sin cabeceras ni cuerpos.
- [x] Apagado ordenado. `Close` deja de reclamar, espera hasta `-drain` (10 s por defecto) a los trabajos en curso, que siguen renovando su lease y pueden completarse, y después para raft. Los que no terminan a tiempo se abandonan sin reportar: su lease vence y otro nodo los reintenta. Esto es un límite: la recuperación tarda lo que dure el lease (30 s por defecto), no es inmediata. Cubierto por `TestCloseDrainsInFlightJob` y `TestCloseAbandonsJobsAfterDrainTimeout`. `Abort` es la caída abrupta, que usan las pruebas de failover.
- [x] Alta y baja de nodos. **Punto (a) cerrado**: rutas `/internal/members` con certificado de administrador, y revocación de administradores por Raft (`TestRevokedAdminLosesAccessEverywhere`). **Punto (b) cerrado**: cada nodo anuncia su dirección HTTP en el log (`PUT /internal/nodes/{id}/http`), y ya no hace falta editar `-peers` en los demás (`TestJoinedNodeNeedsNoPeersEditElsewhere`, `TestAddressesComeFromTheLogWithoutSeeds`). La replicación de blobs llega a un votante que solo se conoce por el log (`TestReplicationReachesVoterFoundOnlyInTheLog`, que falla si se ignora el log). **Punto (c) cerrado:** prueba de procesos reales que une un cuarto nodo, quita uno de los originales, lo apaga y comprueba que ningún trabajo confirmado se pierde en los nodos vivos y que el cluster sigue aceptando con tres votantes (`TestMembershipChangeLosesNoConfirmedJob`). Repetida con carga concurrente sin fallos. **Implementado a nivel de Raft y expuesto en `/internal/members`** (probado por `TestMembersRoutesNeedAdminCertificate`). Cerrado en este punto. El certificado de administrador ya existe: solo puede cambiar la membresía, y un certificado de nodo recibe 403. **Implementado a nivel de Raft**: `Node.AddVoter`, `Node.RemoveVoter` y `Node.Members`. Probado en proceso: tras quitar un votante, el quórum se recalcula sobre los restantes, y con un solo votante vivo no se confirma nada (`TestRemoveVoterShrinksQuorum`, `TestJoinAddsVoters`). **Límites:** la administración por HTTP no distingue administrador de nodo (ver sección 9). Un nodo solo puede anunciar su propia dirección, pero no hay prueba de que la dirección anunciada sea la suya, aparte de la verificación TLS al conectar.
- [x] TLS entre nodos (mTLS, TLS 1.3) y certificados de nodo emitidos por la CA. Cubierto por `TestRaftOverMTLSReplicates`, `TestInternalRoutesRequireNodeCertificate` y las pruebas de procesos.
- [x] Procedimiento de backup y restauración del estado (`storage.Backup`, `storage.Restore`). La copia exige el nodo parado: un `flock` de bbolt lo comprueba y se niega si el nodo está en marcha. El keyring de cifrado no va en la copia: es un fichero aparte que hay que guardar por separado, porque sin él los blobs no se leen. Cubierto por `TestBackupAndRestoreKeepState`.
- [x] Pruebas de caos. **Cubierto:** reinicios aleatorios de un nodo, con escrituras antes, durante y después. Ningún trabajo confirmado se pierde, todos los nodos convergen al mismo estado y se cumplen los invariantes de la FSM (`TestChaosAcknowledgedJobsSurviveRestarts`; 20 ejecuciones con semillas distintas sin fallo). **Partición del líder (en memoria):** el líder queda aislado en ambos sentidos. Su escritura no se confirma, la mayoría elige líder nuevo y sigue confirmando, y al curar la partición el líder viejo converge sin trabajos fantasma (`TestLeaderPartitionKeepsConfirmedJobs`; falla si se quitan los cortes). **Caída simultánea de dos nodos:** en memoria (`TestTwoNodesCrashSimultaneously`) y con procesos reales que reciben SIGKILL a la vez (`TestProcessesSurviveDoubleCrash`). El superviviente no confirma escrituras sin quórum. Al volver los dos, lo confirmado antes sigue ahí y los nodos convergen. Una escritura que da timeout puede confirmarse después: la prueba no exige que esté ausente, exige que todos los nodos tengan el mismo estado.

**Latencia inyectada:** `TestProcessesWorkUnderLatency` pasa el tráfico entre nodos por un proxy TCP de prueba que retrasa 30 ms por sentido. Con el heartbeat de producción (1 s, lease de 500 ms) el cluster confirma las 20 escrituras sin fallos, con mediana de POST de unos 186 ms. Con `-heartbeat 100ms` el lease del líder es de 50 ms y el líder da el paso atrás con ese retraso. Es el comportamiento esperado: el RTT debe quedar muy por debajo de `heartbeat/2`.

**Laboratorio con contenedores (red real entre nodos).** Tres contenedores `dispatch-node:lab` en una red privada `172.28.0.0/24`, cada uno con su propia pila de red, en `/home/juliotorres/dispatch-lab` (fuera del repo):
- **Partición del líder:** `iptables` dentro del contenedor corta el tráfico en ambos sentidos con los otros dos nodos. Los supervivientes eligen líder nuevo y confirman; el líder aislado responde `503` a sus escrituras. Al curar, converge a un único estado (mismo digest) y sin trabajos fantasma. Script: `partition-test.sh`.
- **Latencia inyectada:** `tc netem` con 30 ms de salida en cada nodo. El `POST` pasa de p50 7,4 ms (p99 11,7) a p50 280 ms (p99 331). Es coherente con varios viajes por confirmación. Con una red local real, de sub-milisegundo, el objetivo de p99 < 50 ms de la sección 17 no se ve afectado por esta prueba; a 30 ms por salto, sí.
- **Caída simultánea de dos nodos:** SIGKILL a dos contenedores a la vez. El superviviente responde `503` sin confirmar. Al reiniciarlos, lo confirmado antes sigue y todos los nodos coinciden.

Limitación: los tres contenedores comparten un solo host, así que no es medición de tres máquinas (punto 3). Los escenarios de caos sí son reales a nivel de red y de proceso.

**Criterio:** las pruebas de caos no producen trabajos perdidos confirmados ni generaciones solapadas. Las métricas permiten detectar pérdida de quórum y crecimiento de la cola.

## 16. Consideraciones y riesgos

### Disponibilidad frente a consistencia

Dispatch elige consistencia (CP). Con una partición que deja sin quórum a la mayoría, las escrituras fallan con `503`. Es una decisión deliberada: un trabajo aceptado debe poder recuperarse.

### Latencia de escritura

Cada `202` requiere un commit de Raft (mayoría) y la replicación del payload. La latencia de escritura será mayor que en un servicio de una sola máquina. Hay que medirla desde la Fase 3 y no optimizarla antes.

### Duplicados en la ejecución

At-least-once es inevitable con HTTP. Mitigaciones: `Idempotency-Key` (en Dispatch), reintentos solo para métodos idempotentes por defecto, y la posibilidad de que el destino acepte una clave idempotente propia.

### Reloj

Los leases dependen de los instantes que propone cada nodo. Si el reloj del proponente va adelantado, un lease puede expirar antes de tiempo. La fencing token evita corrupción del estado, pero puede producir una ejecución HTTP duplicada. Mitigación: NTP obligatorio y monitorización de la deriva.

### Crecimiento del log y de los blobs

El log crece con cada comando. Los snapshots lo compactan. Los blobs crecen con los payloads y resultados; necesitan política de retención y limpieza. Sin ellas, el disco se llena.

### Tolerancia limitada

Con tres nodos, Dispatch tolera un fallo. Dos caídas simultáneas detienen las escrituras. Para más tolerancia habrá que pasar a cinco nodos, con mayor coste de replicación.

### Consistencia de payloads

La replicación de blobs no es transaccional con Raft. Un fallo entre la replicación y el commit deja blobs huérfanos, que la limpieza elimina. Un fallo tras el commit no puede dejar un trabajo sin payload, porque el blob ya está en una mayoría.

### Complejidad operativa

Raft exige entender elección de líder, reconfiguración y recuperación. Los errores de operación pueden causar pérdida de quórum o divergencias si se fuerza una promoción. Los procedimientos de recuperación deben documentarse y probarse.

### Reutilización de código de terceros

No se implementa un protocolo de consenso propio. Se usa `hashicorp/raft`. Es una primera opción, no una dependencia irreversible: `etcd/raft` es la alternativa de menor nivel y mayor control, y conviene conservarla como plan B.

### Seguridad del proxy

Un proxy saliente es una superficie de ataque (SSRF, exfiltración de credenciales, abuso como proxy abierto). Las validaciones de la sección 11 son obligatorias, no opcionales.

### Privacidad de los resultados

Las respuestas pueden contener datos personales. Hay que definir retención, acceso y cifrado en reposo antes de usarlo con datos reales.

## 17. Resultados esperados

### Funcionales

- Ningún trabajo confirmado (`202`) se pierde ante la caída de un nodo, con un cluster de tres nodos en funcionamiento.
- Ningún trabajo se ejecuta con dos generaciones de lease simultáneas en las pruebas de caos.
- Un cliente que reintenta con la misma `Idempotency-Key` no genera trabajos duplicados.
- Un cluster sin quórum no confirma escrituras.
- Un nodo que vuelve tras una caída recupera el estado completo, por log o snapshot.

### De seguridad

- Ninguna petición saliente llega a redes privadas, loopback o metadata cloud.
- No se escriben credenciales en logs ni métricas.

### De rendimiento (objetivos a validar)

Estos valores son hipótesis de partida, no garantías. Se medirán en la Fase 6 en condiciones documentadas.

| Métrica | Objetivo inicial |
|---|---|
| Latencia de `POST` con quórum, en red local | p99 < 50 ms |
| Latencia de consulta de estado | p99 < 10 ms |
| Tiempo desde `pending` hasta `processing` con workers libres | p99 < 1 s |
| Conexiones TCP nuevas por petición a un mismo host con tráfico sostenido | Cercano a cero |

### Medición de la fase 6 (este equipo)

Prueba `TestLoadAPI` (`DISPATCH_LOAD=1`): cluster de tres nodos con la API HTTPS y mTLS reales, 2000 trabajos, 16 clientes concurrentes, cada uno contra un nodo al azar (los followers reenvían al líder). Transporte raft **en memoria**, sin red entre nodos.

| Medida | Resultado | Objetivo (sección 17) |
|---|---|---|
| Latencia de `POST` (`202`), p50 / p95 / p99 | 7,1 ms / 14,9 ms / 22,2 ms | p99 < 50 ms en red local |
| Latencia de consulta de estado, p50 / p95 / p99 | 0,6 ms / 4,8 ms / 7,9 ms | p99 < 10 ms |
| Throughput de aceptación | 1756 POST/s | No hay objetivo; se espera que sea bajo, porque el líder serializa |
| Consultas que devuelven 404 justo tras un `202`, sin cabecera | 223 de 2000 (11 %) | Ninguno con `X-Dispatch-Min-Index` (ver abajo) |
| Igual, con `X-Dispatch-Min-Index` | 0 de 2000 (2 ejecuciones) | 0 |

**Cómo leer estas cifras:**

- Miden el coste de la API, el cifrado HTTPS, la replicación del log y el reenvío entre nodos, en un solo equipo. No miden la red. Con red real, la latencia de quórum sube con el RTT entre nodos. Esa parte queda sin medir.
- **Lectura de la membresía en cada réplica.** Desde que los votantes se leen de Raft en cada `POST`, se comprobó con una comparación A/B en la misma carga (tres ejecuciones cada una): leer las semillas o leer Raft dan la misma mediana, 8,3 a 8,6 ms. El coste de leer la configuración no es medible aquí. El equipo tenía carga de fondo (promedio 7,7), así que estas cifras no son comparables con las de antes.
- **Lecturas desactualizadas.** Las consultas se sirven desde el nodo que recibe la petición, y un follower puede no haber aplicado aún la entrada recién confirmada. Un cliente que hace `POST` y después `GET` sobre otro nodo puede recibir 404 durante unos milisegundos. El cliente evita esto con `X-Dispatch-Min-Index`. Sin esa cabecera, el nodo espera solo si va atrasado (ver "Consultar estado"). Sin cabecera, la espera por hueco redujo los 404 de 548 a 223 por cada 2000 consultas. Los 223 restantes son la ventana del heartbeat, que solo cubre la cabecera. Con la cabecera, 0 en dos ejecuciones de `TestLoadAPI` con `DISPATCH_LOAD_TOKEN=1`. Las cifras son de un solo equipo y transporte en memoria.

### Medición con procesos reales (este equipo)

`TestLoadProcesses` (`DISPATCH_LOAD=1`) arranca tres procesos `dispatchd`, con transporte raft TCP entre procesos y HTTPS, cada uno con su puerto. 2000 trabajos, 16 clientes concurrentes. Cada `POST` va a un nodo al azar y cada consulta, a otro nodo distinto, sin cabecera de token. La red es loopback, así que mide el stack de red del equipo pero no la latencia de una red real.

| Medida | Rango en tres ejecuciones tras el arreglo | Objetivo (sección 17) |
|---|---|---|
| Latencia de `POST` (`202`), p50 / p99 | 12,1 a 13,0 ms / 26 a 27 ms | p99 < 50 ms en red local |
| Latencia de consulta en otro nodo, p50 / p99 | 1,8 a 1,8 ms / 9,2 a 9,6 ms | p99 < 10 ms |
| Throughput de aceptación | 995 a 1037 POST/s | No hay objetivo |
| Consultas 404 justo tras el `202`, sin cabecera | 245 a 300 de 2000 | Ninguno con cabecera |

El objetivo de consulta (p99 < 10 ms) se cumple en las tres ejecuciones. Estas cifras son posteriores al arreglo de réplicas; las medidas anteriores (con el fallo) daban POST p99 de 28 a 42 ms.

**Fallo intermitente de réplicas (resuelto).** Unas 1 de cada 50 ejecuciones fallaban con `503 no se replicó el payload a una mayoría`. La causa estaba en `replicate`, no en la red ni en los proxies: al alcanzarse el quórum, la función cancelaba las PUT de blob que seguían en vuelo. Con respuestas `204` sin cuerpo, el transporte de Go devuelve la conexión al pool antes de entregar la respuesta. Si la cancelación llega en ese instante, cierra una conexión que ya tiene otra petición, y esa petición falla con `context canceled` aunque su contexto esté vivo. Con keep-alive desactivado el fallo desaparecía, porque no hay conexión compartida que reutilizar.

El arreglo: las réplicas ya no heredan la cancelación al alcanzar el quórum ni al irse el cliente; las acota solo `a.opt.Timeout`. Resultado: 0 fallos en 200 ejecuciones en memoria (`TestLoadAPI`) y 0 en 150 con procesos reales (`TestLoadProcesses`). Esta prueba es estadística: confirma el arreglo, no lo demuestra. La causa se verificó con instrumentación de la biblioteca estándar (overlay), que mostró el `cancelRequest` sobre la conexión ya entregada.

### Lo que no se espera

- Exactly-once de la petición HTTP externa.
- Alto throughput de escritura: el cluster serializa las escrituras en el líder.
- Escalado horizontal de escrituras: añadir nodos aumenta tolerancia a fallos, no capacidad de escritura.

## 18. Comparación con una cola tradicional

Se compara Dispatch con las opciones habituales para el mismo problema: desacoplar la recepción de peticiones de su ejecución.

### Tabla comparativa

| Criterio | Atlas Dispatch | RabbitMQ (colas quorum) | Amazon SQS | Kafka | Redis (Sidekiq/BullMQ) | PostgreSQL (`SKIP LOCKED`) |
|---|---|---|---|---|---|---|
| Dependencias externas | Ninguna | Broker | Servicio gestionado | Cluster de brokers + ZooKeeper o KRaft | Redis | Base de datos |
| Consenso | Raft propio del cluster | Raft en colas quorum | Gestionado | Replicación con líder | Depende de la configuración | Depende de la base de datos |
| Durabilidad antes del `202` | Mayoría de nodos | Confirmación de publicación | Confirmación del servicio | Confirmación según `acks` | Depende de persistencia | Commit de la transacción |
| Semántica de entrega | At-least-once | At-least-once | At-least-once (estándar); deduplicación en FIFO | At-least-once | At-least-once | At-least-once |
| Modelo de reintentos | Dispatch, según clasificación HTTP | Consumidor, con DLQ | Consumidor, con DLQ y visibilidad | Consumidor | Librería | Aplicación |
| Retención del resultado HTTP | Sí, integrada | No, debe añadirse | No, debe añadirse | No, debe añadirse | Parcial | Sí, en tabla |
| Lógica HTTP (SSRF, pool, timeouts) | Integrada | Fuera de alcance | Fuera de alcance | Fuera de alcance | Fuera de alcance | Fuera de alcance |
| Throughput de escritura | Limitado por el líder | Alto | Muy alto | Muy alto | Alto | Moderado |
| Orden de procesamiento | Por disponibilidad | Por cola | Best effort (estándar) o FIFO | Por partición | Por cola | Por consulta |
| Escala horizontal de escrituras | No | Parcial | Sí | Sí (particiones) | Parcial | Limitada |
| Madurez y ecosistema | Nuevo | Muy alto | Muy alto | Muy alto | Alto | Muy alto |
| Coste operativo | Un solo artefacto, pero Raft exige cuidado | Medio | Bajo (gestionado) | Alto | Medio | Bajo si ya existe la base de datos |

### Cómo se compara en la práctica

**Lo que Dispatch aporta frente a una cola tradicional:**

- **Una sola pieza.** No hay broker, base de datos ni almacén de resultados aparte. El estado, la cola, los resultados y la recuperación viven en el mismo cluster.
- **Semántica específica de HTTP.** Pool de conexiones, timeouts, clasificación de errores, validación SSRF y estado consultable por URL están integrados. Con una cola genérica hay que escribirlos en cada consumidor.
- **Durabilidad antes del `202`.** La confirmación al cliente significa que el trabajo ya está replicado en una mayoría, no solo encolado en un nodo.
- **Control de la recuperación.** Los leases, las generaciones y la expiración se definen en el mismo sistema que guarda el estado, sin depender del comportamiento de un consumidor externo.

**Lo que una cola tradicional hace mejor:**

- **Throughput.** Un broker o un servicio gestionado escribe órdenes de magnitud más mensajes por segundo. Dispatch serializa las escrituras en el líder.
- **Escalado de escrituras.** Kafka y SQS particionan la carga. Dispatch no.
- **Madurez.** Décadas de operación, herramientas, documentación y conocimiento del equipo.
- **Patrones de mensajería.** Fan-out, routing, prioridades, consumer groups y dead-letter queues tienen implementaciones probadas. Dispatch no los implementa en su alcance actual.

**Cuándo elegir una cola tradicional en lugar de Dispatch:**

- Se necesitan miles de escrituras por segundo sostenidas.
- Los consumidores no son peticiones HTTP sino lógica de negocio arbitraria.
- Se necesita fan-out, routing o priorización compleja.
- El equipo ya opera un broker o una base de datos y no quiere añadir un cluster de consenso.

**Cuándo Dispatch tiene sentido:**

- El trabajo principal es ejecutar peticiones HTTP salientes de forma fiable y controlada.
- No se quiere depender de infraestructura externa para la cola.
- Es importante que un `202` signifique durabilidad replicada, no solo encolado.
- El volumen es moderado y la prioridad es la corrección sobre el throughput.

**Nota sobre el enfoque PostgreSQL:** `SKIP LOCKED` sobre una tabla es una alternativa sólida y mucho más simple para un volumen moderado. Su debilidad frente a Dispatch es que la base de datos se convierte en dependencia y punto único de fallo, salvo que se replique aparte. Dispatch elige eliminar esa dependencia a costa de implementar consenso.

## 19. Tecnologías

| Área | Tecnología |
|---|---|
| Lenguaje | Go |
| API HTTP | Gin |
| Consenso | `hashicorp/raft` (alternativa de referencia: `etcd/raft`) |
| Almacenamiento local | Embebido, por decidir en Fase 2 (BoltDB/bbolt u otro) |
| Cliente HTTP | `net/http` con `http.Transport` compartido |
| Métricas | Prometheus |

No se usan PostgreSQL, Redis, NATS, Kafka ni RabbitMQ, ni como dependencia ni como opción por defecto.

## 20. Principios de diseño

- Mantener una responsabilidad clara y acotada: recibir, persistir y ejecutar peticiones HTTP.
- Priorizar la corrección y la recuperación sobre la disponibilidad.
- Si no se puede garantizar la integridad de una operación, no ejecutarla.
- No garantizar semánticas que HTTP no permite garantizar.
- Evitar infraestructura distribuida innecesaria: un solo artefacto, sin servicios externos.
- No implementar consenso propio.
- Separar la coordinación distribuida de la ejecución HTTP.
- Diseñar para concurrencia desde el principio; implementar por fases.
- Probar fallos y recuperación antes que optimizar rendimiento.
- Justificar cada decisión por sus consecuencias técnicas, no por preferencias.

---

**OnnaSoft — Atlas Dispatch**
