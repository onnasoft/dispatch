# Atlas Dispatch — Modelo de datos y criterios de implementación

> Las decisiones concretas están en `DECISIONES.md` y prevalecen sobre este documento si hay contradicción.

## 1. Objetivo

Atlas Dispatch es un sistema de ejecución asíncrona y persistente de peticiones HTTP.

Su flujo principal:

1. Recibir una petición HTTP.
2. Validarla.
3. Persistirla de forma durable.
4. Responder `202 Accepted` con un identificador y una URL para consultar su estado.
5. Ejecutarla mediante workers.
6. Registrar el resultado.
7. Gestionar reintentos, concurrencia y recuperación ante fallos.

El sistema debe funcionar como un cluster independiente, sin depender de PostgreSQL, Redis, Kafka, NATS u otros servicios externos para su funcionamiento esencial.

## 2. Principios arquitectónicos

- Priorizar integridad y consistencia de datos.
- Si el cluster pierde quorum, detener las operaciones que requieran consenso.
- No confirmar trabajos que no puedan recuperarse.
- Evitar ejecuciones simultáneas no autorizadas del mismo trabajo.
- Separar la coordinación distribuida de la ejecución HTTP.
- Mantener una arquitectura sencilla y evolucionarla según necesidades reales.
- No introducir tecnologías o abstracciones únicamente por demostrar conocimientos.

Las decisiones de diseño son propuestas revisables. Si existe una alternativa mejor, debe explicarse con sus ventajas, desventajas y consecuencias.

## 3. Modelo de datos propuesto

### Job

Representa el estado y los metadatos de un trabajo.

Campos conceptuales:

- ID
- Status
- Attempts
- MaxAttempts
- CreatedAt
- UpdatedAt
- AvailableAt
- Lease (concesión actual, con su generación)
- Version
- IdempotencyKey (opcional, D-07)
- RequestPayloadReference (sha256 y tamaño)
- ResultPayloadReference (sha256 y tamaño)

### HTTPRequest

Representa la petición que debe ejecutarse.

- Method
- URL
- Headers
- Body
- Timeout

### HTTPResult

Representa la respuesta obtenida del servidor remoto.

- StatusCode
- Headers
- Body
- Duration

Debe distinguirse entre:
- Una respuesta HTTP válida, incluso si contiene un código 4xx o 5xx.
- Un error de transporte, DNS, conexión o timeout.
- Un error interno de Dispatch.

### JobLease

Representa la reclamación temporal de un trabajo.

- NodeID
- WorkerID
- ExpiresAt
- Generation

Generation funciona como fencing token. Las actualizaciones de workers con generaciones obsoletas deben ser rechazadas.

### JobAttempt

Historial de cada ejecución.

- JobID
- Number
- NodeID
- WorkerID
- Generation
- StartedAt
- FinishedAt
- StatusCode
- Error
- Duration
- Outcome

No debe almacenar copias innecesarias de los cuerpos HTTP.

### ClusterNode

Información operacional de los nodos.

- ID
- Address
- Status
- JoinedAt
- LastSeen

La membresía de Raft es la autoridad sobre los miembros del cluster. Esta estructura no debe convertirse en una segunda fuente de verdad.

## 4. Estados de los trabajos

Propuesta inicial:

- pending
- processing
- completed
- failed
- cancelled

Los reintentos pueden representarse mediante `pending` y `AvailableAt`, sin necesidad de mantener un estado independiente `retrying`. Las transiciones permitidas están en `DECISIONES.md`, D-03.

El modelo debe permitir:

- Crear un trabajo.
- Reclamarlo.
- Renovar su lease.
- Finalizarlo.
- Programar un nuevo intento.
- Cancelarlo.
- Recuperarlo después de una caída.

Claude debe evaluar si esta máquina de estados es suficiente y proponer una transición explícita para cada operación.

## 5. Almacenamiento de payloads

Separar metadatos y payloads.

Los metadatos contienen información necesaria para consultar y administrar trabajos.

Los payloads contienen:

- Request body.
- Response body.
- Headers y otros datos asociados cuando corresponda.

Los cuerpos HTTP no deben incluirse indiscriminadamente en el log de Raft.

El almacenamiento de payloads debe contemplar:

- Persistencia durable.
- Replicación entre nodos.
- Checksums para verificar integridad.
- Referencias desde los registros de trabajos.
- Límites de tamaño.
- Políticas de retención.
- Protección de información sensible.

**Regla fundamental:** el payload debe estar almacenado de forma durable y recuperable antes de confirmar el trabajo mediante `202 Accepted`.

La implementación inicial puede utilizar un almacenamiento de archivos local replicado entre nodos, siempre que se defina correctamente el protocolo de escritura, confirmación y recuperación.

No asumir que guardar el archivo en el nodo que recibió la petición es suficiente.

El protocolo concreto (escritura con `fsync`, replicación a mayoría, verificación de checksum, commit en Raft y recolección de blobs huérfanos) está en `DECISIONES.md`, D-06.

## 6. Consistencia y Raft

La propuesta actual utiliza Raft como autoridad para el estado compartido.

Cada nodo mantiene almacenamiento local y participa en el consenso.

- El líder coordina las escrituras.
- Los followers replican el log.
- Las operaciones se confirman cuando alcanzan quorum.
- Cualquier nodo puede recibir solicitudes.
- Los nodos que no son líderes pueden reenviar operaciones al líder.
- Los workers pueden ejecutarse en todos los nodos.

Si no existe quorum, no se deben confirmar nuevas operaciones que requieran consenso.

El modelo debe considerar:

- Snapshots.
- Recuperación de nodos.
- Replicación de logs.
- Cambios de liderazgo.
- Reconfiguración de miembros.
- Lecturas consistentes.

## 7. Ejecución y recuperación

Los workers deben reclamar trabajos mediante una operación coordinada por Raft.

La reclamación debe ser exclusiva y quedar registrada en el estado consensuado.

La ejecución HTTP ocurre fuera de la FSM.

Después de ejecutar la petición, el worker registra el resultado mediante otra operación consensuada.

### Semántica de ejecución

El sistema debe asumir `at-least-once`.

No es posible garantizar exactamente una ejecución de una petición HTTP externa únicamente mediante Raft.

Ejemplo:

1. El worker envía un POST.
2. El servidor remoto procesa la petición.
3. El worker cae antes de registrar el resultado.
4. Dispatch recupera el trabajo.
5. Otro worker podría ejecutar nuevamente el POST.

Se deben estudiar mecanismos de idempotencia para reducir las consecuencias de estas situaciones.

Las peticiones no idempotentes no deberían reintentarse automáticamente sin una política explícita.

## 8. Leases y fencing tokens

La expiración de un lease no debe depender de decisiones locales dentro de la FSM.

Las operaciones temporales deben convertirse en comandos explícitos y consensuados.

Ejemplos:

- ClaimJob
- RenewLease
- ExpireLease
- CompleteJob

Cada nueva reclamación incrementa Generation.

Los instantes que usan estas operaciones los asigna el proponente en el propio comando, nunca la FSM con su reloj local (`DECISIONES.md`, D-04).

Las operaciones de workers con generaciones antiguas deben rechazarse.

Hay que recordar que el fencing token protege el estado de Dispatch, pero no puede detener una petición HTTP externa que ya haya sido enviada por un worker obsoleto.

## 9. Seguridad

La seguridad es parte fundamental del diseño.

Considerar:

- Protección contra SSRF.
- Bloqueo de localhost, redes privadas y direcciones de metadata cloud por defecto.
- Validación de DNS y de la dirección IP efectiva de conexión.
- Control de redirecciones.
- Límites de tamaño y tiempo.
- Autenticación y autorización entre nodos.
- Cifrado de comunicaciones.
- Cifrado de payloads en reposo.
- Protección de headers y credenciales.
- Redacción de secretos en logs y métricas.
- Protección contra proxy abierto.

## 10. Métricas y observabilidad

Las métricas deben concentrarse en metadatos y comportamiento del sistema.

Ejemplos:

- Trabajos recibidos.
- Trabajos pendientes.
- Trabajos procesándose.
- Trabajos completados.
- Trabajos fallidos.
- Duración de ejecución.
- Latencia de cola.
- Número de reintentos.
- Tiempo de espera.
- Workers activos.
- Estado del cluster.
- Estado de replicación.
- Uso de almacenamiento.

Los cuerpos HTTP no deben utilizarse como dimensiones de métricas.

Si se necesita inspeccionar un payload, debe hacerse mediante un mecanismo de consulta controlado, separado de la observabilidad.

## 11. Alcance de la primera versión

Priorizar:

1. Cluster funcional de tres nodos.
2. Persistencia distribuida.
3. Creación de trabajos.
4. Consulta de estado.
5. Reclamación coordinada.
6. Ejecución HTTP.
7. Registro de resultados.
8. Recuperación después de caídas.
9. Reintentos básicos.
10. Métricas esenciales.

Aplazar:

- Workflows.
- Scheduling avanzado.
- Priorización sofisticada.
- Distribución inteligente de workers.
- Afinidad mediante consistent hashing.
- Procesamiento batch.
- Optimizaciones prematuras.

## 12. Instrucciones para Claude

Antes de implementar:

1. Examina el repositorio actual y comprende su estructura.
2. Identifica qué componentes ya existen y cuáles faltan.
3. Compara el modelo de datos propuesto con la implementación actual.
4. Identifica inconsistencias, riesgos y decisiones que todavía no están suficientemente definidas.
5. Revisa especialmente el protocolo de persistencia y replicación de payloads.
6. Comprueba que la FSM sea determinista.
7. Analiza las condiciones de carrera en reclamación, expiración y finalización de trabajos.
8. Evalúa las consecuencias de perder quorum.
9. Propón cambios si encuentras alternativas mejores.

No reescribas todo el proyecto sin justificarlo.

No implementes un sistema de consenso propio.

No introduzcas servicios externos como dependencias obligatorias.

No agregues complejidad que no sea necesaria para demostrar las propiedades fundamentales del sistema.

### Criterio final

El objetivo no es implementar literalmente este documento.

El objetivo es construir Atlas Dispatch como un producto confiable, recuperable y distribuido.

Las decisiones pueden cambiar cuando la investigación, los experimentos o la implementación demuestren que existe una solución mejor.

Justifica los cambios por sus consecuencias técnicas, no por preferencias personales o por utilizar una tecnología determinada.