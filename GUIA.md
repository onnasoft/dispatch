# Atlas Dispatch — Arquitectura distribuida y modelo de consistencia

> Las decisiones concretas están en `DECISIONES.md` y prevalecen sobre este documento si hay contradicción.

## 1. Contexto y objetivo

Atlas Dispatch es un componente de OnnaSoft orientado a recibir solicitudes HTTP, persistirlas y ejecutarlas de manera asíncrona.

El cliente envía una solicitud y recibe inmediatamente una respuesta `202 Accepted`, siempre que el trabajo haya sido persistido y confirmado correctamente.

Dispatch se encarga de:

- Recibir y validar solicitudes.
- Persistir trabajos.
- Administrar estados y resultados.
- Distribuir trabajos entre workers.
- Ejecutar solicitudes HTTP.
- Gestionar reintentos.
- Recuperar trabajos después de fallos.
- Exponer el estado y resultado de los trabajos.

El objetivo arquitectónico es que Dispatch evolucione hacia un cluster distribuido propio, sin depender de servicios externos como PostgreSQL, Redis, NATS o Kafka para su funcionamiento central.

Cada nodo debe disponer de almacenamiento local persistente y participar en la coordinación del cluster.

## 2. Filosofía de diseño

La prioridad principal es la integridad y consistencia de la información.

La decisión tomada es priorizar consistencia sobre disponibilidad durante particiones de red.

En términos del teorema CAP, Dispatch adopta un comportamiento CP:

- Si existe quorum, el cluster puede aceptar operaciones que requieren consenso.
- Si pierde quorum, debe dejar de aceptar escrituras y operaciones que puedan producir estados contradictorios.
- Los nodos aislados no pueden continuar tomando decisiones independientes.
- La disponibilidad se recupera cuando vuelve a existir quorum.

Principio fundamental:

**Si Dispatch no puede garantizar la integridad de una operación, debe preferir no ejecutarla.**

Esto no significa que la consistencia fuerte garantice por sí sola seguridad absoluta, ausencia de corrupción o ejecución HTTP exactamente una vez. Esas propiedades necesitan mecanismos adicionales.

## 3. Arquitectura distribuida propuesta

Se propone utilizar HashiCorp Raft como primera alternativa para implementar el consenso distribuido.

Repositorio:
https://github.com/hashicorp/raft

Documentación:
https://github.com/hashicorp/raft/blob/main/README.md

Cada nodo tendrá:

- API HTTP.
- Almacenamiento persistente local.
- Implementación del protocolo Raft.
- Máquina de estados de trabajos.
- Scheduler.
- Pool de workers HTTP.
- Comunicación con otros nodos.
- Métricas y administración.

No se instalará una base de datos externa.

### 3.1. Nodos

Todos los nodos son participantes del cluster y pueden convertirse en líderes.

Raft define tres roles:

- Follower.
- Candidate.
- Leader.

El líder coordina las operaciones de escritura que requieren consenso.

Los followers mantienen réplicas del log y del estado comprometido.

El liderazgo no implica que el nodo sea el único que puede ejecutar trabajos. Los workers pueden ejecutarse en todos los nodos.

### 3.2. Quorum

Para la primera versión se propone un cluster de tres nodos votantes.

| Nodos | Quorum | Fallos tolerados |
|---|---:|---:|
| 1 | 1 | 0 |
| 3 | 2 | 1 |
| 5 | 3 | 2 |
| 7 | 4 | 3 |

Se recomienda comenzar con tres nodos.

Los nodos deberían distribuirse entre máquinas físicas o zonas de disponibilidad diferentes.

Tres procesos en una misma máquina no representan tolerancia real a la pérdida de esa máquina.

## 4. Flujo de recepción de trabajos

El nodo que recibe una solicitud HTTP no necesita ser el líder.

Ejemplo:

1. El cliente envía `POST /api/v1/requests` al nodo A.
2. El nodo A comprueba quién es el líder actual.
3. Si A es follower, reenvía la operación al líder.
4. El líder propone una operación `CreateJob`.
5. Raft replica la operación.
6. Una mayoría confirma la operación.
7. La máquina de estados aplica el cambio.
8. El nodo que recibió la solicitud devuelve `202 Accepted` con el identificador del trabajo.

La respuesta `202` nunca debe enviarse antes de que la operación esté comprometida.

Si no existe quorum, la API devuelve un error temporal, por ejemplo `503 Service Unavailable`.

No se debe guardar primero el trabajo en un almacenamiento local independiente para después notificar al líder. La autoridad sobre el estado del trabajo debe ser el registro comprometido por Raft.

## 5. Asignación y ejecución de trabajos

Se decidió que todos los nodos pueden disponer de workers.

El líder no necesita ejecutar todos los trabajos ni administrar manualmente cada worker.

El flujo propuesto:

1. Un worker detecta un trabajo pendiente.
2. Solicita reclamarlo mediante una operación `ClaimJob`.
3. La operación pasa por Raft.
4. La máquina de estados valida que el trabajo pueda reclamarse.
5. Si se confirma, el worker obtiene la concesión.
6. Ejecuta la petición HTTP fuera de la máquina de estados.
7. Registra el resultado mediante una nueva operación consensuada.

Las reclamaciones deben ser exclusivas.

No se debe permitir que dos workers obtengan simultáneamente una concesión válida para el mismo trabajo.

### 5.1. Leases y fencing tokens

Se propone utilizar leases y generaciones de ejecución.

Ejemplo conceptual:

```go
type JobLease struct {
    JobID      string
    WorkerID   string
    ExpiresAt  time.Time
    Generation uint64
}
```

La generación aumenta con cada nueva reclamación.

Esto permite rechazar operaciones de workers antiguos que intenten modificar el estado después de perder su concesión.

El vencimiento de leases debe decidirse mediante operaciones coordinadas y tiempos controlados por el estado replicado, no mediante decisiones locales independientes.

Un lease no garantiza que una petición HTTP externa no se ejecute dos veces. Solamente permite controlar quién tiene autoridad para modificar el estado de Dispatch.

## 6. Máquina de estados

La máquina de estados debe ser determinista.

Comandos iniciales propuestos:

- `CreateJob`
- `ClaimJob`
- `RenewLease`
- `ExpireLease`
- `CompleteJob`
- `RetryJob`
- `FailJob`
- `CancelJob`

Cada comando incluye el instante `at` asignado por el proponente. La FSM no lee el reloj local (ver `DECISIONES.md`, D-04).

La FSM no debe:

- Ejecutar peticiones HTTP.
- Consultar servicios externos.
- Generar valores aleatorios localmente.
- Tomar decisiones independientes basadas en el reloj del sistema.
- Realizar operaciones que produzcan resultados diferentes en cada nodo.

Los efectos externos ocurren fuera de la FSM y sus resultados se registran mediante nuevos comandos.

### 6.1. Estados de trabajo

Estados iniciales:

- `pending`
- `processing`
- `completed`
- `failed`
- `cancelled`

Los reintentos se representan como `pending` con `available_at` en el futuro (ver `DECISIONES.md`, D-03).

Las transiciones deben estar controladas por la máquina de estados.

No se deben permitir transiciones arbitrarias.

## 7. Persistencia y replicación

Cada nodo debe mantener almacenamiento local durable.

No se utilizará PostgreSQL como dependencia externa.

HashiCorp Raft ofrece interfaces para almacenamiento del log, almacenamiento estable y snapshots.

Se deben estudiar backends embebidos, por ejemplo BoltDB, para persistencia local.

La implementación deberá contemplar:

- Persistencia de logs.
- Persistencia de términos y votos.
- Snapshots.
- Compactación del log.
- Recuperación después de reinicios.
- Sincronización de nodos atrasados.
- Reintegración de nodos.
- Verificación de integridad del almacenamiento.

Los trabajos confirmados deben poder recuperarse dentro del modelo de fallos definido.

### 7.1. Resultados y cuerpos HTTP

No se debe asumir que todos los resultados y cuerpos HTTP son pequeños.

Se propone:

- Mantener metadatos y estados dentro del sistema replicado.
- Evaluar inicialmente la replicación de resultados pequeños.
- Evitar introducir cuerpos HTTP grandes directamente en el log Raft.
- Diseñar una posible capa de almacenamiento de blobs para resultados grandes.

La separación debe permitir que el log de consenso permanezca compacto.

El protocolo concreto de escritura, replicación a mayoría y confirmación de payloads está en `DECISIONES.md`, D-06.

## 8. Semántica de ejecución

Dispatch debe distinguir entre persistencia, reclamación y ejecución.

El hecho de que un trabajo esté comprometido no significa que ya haya sido ejecutado.

Tampoco podemos garantizar exactamente una ejecución de una operación HTTP externa.

Ejemplo de fallo:

1. El worker envía una petición HTTP.
2. El servidor remoto procesa la petición.
3. El worker falla antes de registrar `completed`.
4. Otro worker recupera el trabajo.
5. La petición puede ejecutarse nuevamente.

Por tanto, el modelo inicial será compatible con ejecución `at-least-once`.

Se deben contemplar:

- Idempotency keys.
- Número máximo de intentos.
- Backoff exponencial.
- Jitter.
- Clasificación de errores.
- Reconciliación con sistemas externos cuando sea necesario.

La idempotencia real depende también de que el sistema de destino coopere.

## 9. Comportamiento ante fallos

### 9.1. Caída del líder

- Los followers continúan participando en Raft.
- Se elige un nuevo líder.
- Las operaciones pendientes se reintentan contra el nuevo líder.
- No se deben aceptar escrituras sin confirmación de quorum.

### 9.2. Caída de un follower

El cluster puede continuar operando si conserva quorum.

El nodo recuperado debe sincronizarse con el estado actual.

### 9.3. Pérdida de quorum

El cluster debe detener las operaciones que necesitan consenso.

No debe permitir que nodos aislados acepten trabajos independientemente.

### 9.4. Recuperación

Cuando vuelve a existir quorum:

- Se recupera el liderazgo.
- Se sincronizan los nodos.
- Se identifican trabajos pendientes.
- Se recuperan leases vencidos.
- Se reanudan los workers.

No se debe asumir que una petición HTTP externa fallida o interrumpida no produjo efectos en el destino.

## 10. Seguridad

La consistencia distribuida no sustituye la seguridad de la información.

Se deben contemplar:

- TLS entre nodos.
- Autenticación mutua entre miembros.
- Autorización de operaciones internas.
- Identificadores estables de nodos.
- Integridad de los registros.
- Auditoría de operaciones administrativas.
- Protección del almacenamiento local.
- Control de acceso a resultados.
- Procedimientos seguros de backup y recuperación.

No se debe permitir que un administrador convierta arbitrariamente un nodo aislado en líder sin un procedimiento seguro de recuperación o reconfiguración.

## 11. Componentes arquitectónicos

Se propone separar las responsabilidades en componentes independientes:

### Task Store

Responsable de la persistencia de trabajos y resultados.

### Cluster Membership

Responsable de conocer los nodos y administrar su incorporación y eliminación.

### Consensus Layer

Responsable del consenso, elección de líder y replicación de operaciones.

### Task State Machine

Responsable de las transiciones de estado y validación de operaciones.

### Task Coordinator

Responsable de reclamaciones, leases y coordinación de workers.

### HTTP Worker Pool

Responsable de ejecutar las solicitudes HTTP.

### Scheduler

Responsable de gestionar tiempos, reintentos y trabajos programados.

### API

Responsable de recibir solicitudes y exponer estados y resultados.

Estas responsabilidades deben mantenerse desacopladas para permitir pruebas independientes y evolución futura.

## 12. Tecnologías y decisiones

| Área | Propuesta |
|---|---|
| Lenguaje | Go |
| API | Gin |
| Consenso | HashiCorp Raft |
| Persistencia | Almacenamiento local embebido |
| Transporte HTTP | `net/http` |
| Coordinación | Raft + máquina de estados |
| Ejecución | Workers locales por nodo |
| Base de datos externa | No utilizar |
| Mensajería externa | No utilizar inicialmente |

HashiCorp Raft es la primera opción a evaluar, no una dependencia arquitectónica irreversible.

También debe compararse con etcd Raft, que ofrece un núcleo de consenso de menor nivel y mayor control sobre su integración.

## 13. Roadmap propuesto

### Fase 0: decisiones
- [x] Fijar arquitectura (cluster Raft de tres nodos, sin PostgreSQL).
- [x] Registrar decisiones en `DECISIONES.md`.
- [x] Alinear `README.md`, `GUIA.md` y `MODELODATOS.md`.

### Fase 1: modelo de trabajos

- Definir estructura de Job.
- Definir estados y transiciones.
- Definir comandos.
- Definir reglas de idempotencia.
- Definir reclamaciones y leases.
- Definir semántica de aceptación.

### Fase 2: almacenamiento local

- Implementar persistencia.
- Implementar recuperación.
- Implementar snapshots.
- Probar reinicios y corrupción controlada.

### Fase 3: prototipo Raft

Construir un cluster mínimo de tres nodos.

Probar:

- Elección de líder.
- Replicación.
- Caída del líder.
- Caída de followers.
- Pérdida de quorum.
- Recuperación de nodos.
- Reinicios.
- Sincronización mediante snapshots.

### Fase 4: integración de trabajos

- Integrar la FSM.
- Crear trabajos mediante Raft.
- Reclamar trabajos.
- Renovar leases.
- Completar y reintentar.
- Recuperar trabajos abandonados.

### Fase 5: ejecución HTTP

- Integrar workers.
- Implementar límites de concurrencia.
- Implementar timeouts.
- Implementar reintentos.
- Implementar idempotency keys.
- Guardar resultados.

### Fase 6: operación del cluster

- Incorporación y eliminación de nodos.
- Métricas.
- Administración.
- Seguridad entre nodos.
- Procedimientos de backup y recuperación.
- Pruebas de estrés y fallos de red.

## 14. Instrucciones para el análisis técnico

Antes de implementar:

1. Revisar el repositorio actual de Atlas Dispatch.
2. Revisar la estructura y funcionalidades ya existentes.
3. Identificar decisiones previas que entren en conflicto con esta arquitectura.
4. No reemplazar código existente sin justificarlo.
5. No introducir PostgreSQL, Redis, NATS o Kafka como dependencias obligatorias.
6. No implementar un protocolo Raft propio: utilizar una biblioteca existente.
7. No asumir que una operación HTTP puede ejecutarse exactamente una vez.
8. No introducir consistent hashing como mecanismo de autoridad para reclamar trabajos mientras la exclusión esté garantizada por Raft.
9. No implementar todo el cluster de una sola vez.
10. Priorizar pruebas de fallos y recuperación sobre benchmarks prematuros.

El primer entregable debe ser una propuesta técnica concreta del modelo de datos, máquina de estados y almacenamiento, seguida de un prototipo mínimo de Raft con tres nodos.

No comenzar implementando el producto completo sin validar primero las garantías del diseño.

## 15. Principio rector

Atlas Dispatch debe ser una infraestructura de ejecución asíncrona distribuida que priorice la integridad y la recuperación de trabajos.

Su responsabilidad no es simplemente ejecutar peticiones HTTP en segundo plano: es aceptar compromisos duraderos y administrar su ejecución de manera controlada incluso ante fallos de nodos y comunicaciones.

**La prioridad es la corrección del sistema, no maximizar su disponibilidad a costa de inconsistencias.**