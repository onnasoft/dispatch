# Atlas Dispatch

**Proxy reverso asíncrono con persistencia y despacho de peticiones HTTP.**

Atlas Dispatch es un componente de OnnaSoft Atlas diseñado para recibir solicitudes HTTP, aceptarlas inmediatamente, almacenarlas de forma persistente y ejecutarlas posteriormente mediante un conjunto de workers que reutilizan conexiones HTTP.

Su objetivo es desacoplar la generación de solicitudes de su ejecución, permitiendo controlar la concurrencia, gestionar reintentos y mantener un registro del procesamiento incluso cuando el servicio se reinicia.

## 1. Objetivo

Cuando Atlas necesita consultar una URL, no debería tener que esperar a que termine la petición HTTP para continuar con su propio procesamiento.

En su lugar, puede entregar la solicitud a Atlas Dispatch.

Dispatch se encarga de:

1. Recibir una solicitud HTTP.
2. Validar que la petición pueda ejecutarse.
3. Persistir la solicitud.
4. Responder inmediatamente con `202 Accepted`.
5. Incorporar la solicitud a la cola de ejecución.
6. Despachar la petición mediante un worker disponible.
7. Recibir y almacenar la respuesta.
8. Gestionar errores y reintentos cuando corresponda.

La ejecución de las solicitudes es independiente del ciclo de vida de la petición que las originó.

## 2. Alcance del proyecto

Atlas Dispatch debe mantener una responsabilidad específica: la recepción, persistencia y ejecución asíncrona de solicitudes HTTP.

No pretende convertirse en una plataforma general de API Gateway.

### Funcionalidades principales

- Recepción de solicitudes HTTP.
- Ejecución asíncrona.
- Persistencia de solicitudes pendientes.
- Pool de workers.
- Reutilización de conexiones HTTP mediante Keep-Alive.
- Control de concurrencia global.
- Control de concurrencia por dominio.
- Reintentos configurables.
- Backoff exponencial y jitter.
- Gestión de tiempos de espera.
- Almacenamiento de respuestas y resultados.
- Recuperación de trabajos después de reinicios.
- Métricas operativas.

### Funcionalidades fuera del alcance

- Autenticación y autorización de usuarios.
- Gestión de identidades.
- Gestión de API keys.
- Gestión de usuarios y roles.
- Rate limiting como plataforma de API Gateway.
- Transformación compleja de peticiones.
- Balanceo de carga entre servicios.
- Service discovery.
- Gestión de certificados para clientes.
- Interfaz administrativa compleja.
- Motor de crawling.
- Extracción de documentos.
- Indexación de contenido.

La autenticación, cuando sea necesaria, deberá resolverse en los componentes que consuman Dispatch o mediante infraestructura externa.

## 3. Arquitectura

```text
                    Atlas Core
                        |
                        |
                        v
                Atlas Dispatch API
                        |
                        v
                Request Persistence
                        |
                        v
                 Persistent Queue
                        |
                        v
                Dispatch Scheduler
                        |
                        v
                 HTTP Worker Pool
                        |
             +----------+----------+
             |          |          |
             v          v          v
          Worker 1   Worker 2   Worker N
             |          |          |
             +----------+----------+
                        |
                        v
                   HTTP Client
                 Connection Pool
                   Keep-Alive
                        |
                        v
                    Internet
                        |
                        v
                  Remote Servers
```

### Componentes

| Componente | Responsabilidad |
|---|---|
| API | Recibir solicitudes y devolver identificadores de ejecución |
| Consensus | Raft: elección de líder y replicación del log (`hashicorp/raft`) |
| Persistence | Log de Raft y almacenamiento local de payloads |
| Queue | Estado de los trabajos pendientes, replicado mediante la FSM |
| Scheduler | Seleccionar trabajos y controlar su ejecución |
| Worker Pool | Ejecutar las solicitudes HTTP |
| HTTP Transport | Administrar conexiones reutilizables |
| Retry Manager | Programar reintentos |
| Metrics | Exponer información operativa |

## 4. API

La API debe ser sencilla y orientada a la ejecución asíncrona.

### Enviar una solicitud

`POST /api/v1/requests`

Ejemplo:

```http
POST /api/v1/requests HTTP/1.1
Content-Type: application/json
```

```json
{
  "url": "https://example.com/documentation",
  "method": "GET",
  "headers": {
    "Accept": "text/html"
  },
  "timeout": 30000,
  "max_retries": 3
}
```

Respuesta:

```http
HTTP/1.1 202 Accepted
Content-Type: application/json
```

```json
{
  "id": "request_123",
  "status": "pending",
  "status_url": "/api/v1/requests/request_123"
}
```

El `202 Accepted` solamente debe devolverse después de confirmar en el log de Raft (con quórum) y de replicar el payload a una mayoría de nodos (ver `DECISIONES.md`, D-06).

Si no existe quórum o líder, la respuesta es `503 Service Unavailable`.

El cliente puede enviar el header opcional `Idempotency-Key` para que un reintento de creación no genere un trabajo duplicado (D-07).

### Consultar estado

`GET /api/v1/requests/{id}`

Respuesta:

```json
{
  "id": "request_123",
  "status": "completed",
  "attempts": 1,
  "status_code": 200,
  "created_at": "2026-12-02T15:00:00Z",
  "completed_at": "2026-12-02T15:00:02Z"
}
```

### Consultar resultado

`GET /api/v1/requests/{id}/result`

Devuelve la respuesta HTTP almacenada, incluyendo:

- Código de estado.
- Headers de respuesta.
- Body.
- Duración de ejecución.
- Número de intentos.

### Consultar métricas

`GET /metrics`

Endpoint compatible con Prometheus.

No se necesita construir un dashboard propio para esta primera versión.

## 5. Persistencia

La persistencia es una parte fundamental del proyecto.

Una solicitud aceptada no debe perderse simplemente porque el proceso se reinicie.

La persistencia se realiza en el propio cluster de tres nodos, mediante el log de Raft y almacenamiento local embebido. No se utiliza PostgreSQL ni otra base de datos externa (ver `DECISIONES.md`, D-01).

Los metadatos de cada trabajo se describen en `MODELODATOS.md`. Los cuerpos de petición y respuesta se almacenan como payloads separados, referenciados por su SHA-256.

Los cuerpos de respuesta grandes deberán tener límites configurables y, eventualmente, podrán almacenarse fuera de PostgreSQL.

### Estados

- `pending`: esperando ejecución (incluye los reintentos programados con `available_at`).
- `processing`: siendo procesada.
- `completed`: ejecución finalizada.
- `failed`: ejecución agotó sus posibilidades de recuperación.

### Recuperación

El sistema debe detectar trabajos abandonados.

Si un worker deja de funcionar mientras procesa una solicitud, el sistema debe poder recuperar el trabajo mediante un mecanismo de lease o expiración de bloqueo.

La ejecución debe asumir semántica de entrega al menos una vez (*at-least-once*).

No se debe garantizar ejecución exactamente una vez, porque una interrupción puede ocurrir después de enviar la petición al servidor remoto y antes de registrar el resultado.

## 6. HTTP Connection Pool

Uno de los objetivos principales es evitar crear una conexión TCP nueva para cada solicitud.

Go proporciona `http.Transport`, que permite reutilizar conexiones HTTP mediante Keep-Alive.

El transporte debe configurarse para controlar:

- Máximo de conexiones globales.
- Máximo de conexiones por host.
- Máximo de conexiones idle.
- Tiempo máximo de permanencia de conexiones idle.
- TLS handshake timeout.
- Response header timeout.
- Idle connection timeout.

Las conexiones deben reutilizarse siempre que sea posible.

La reutilización dependerá del destino, protocolo, configuración TLS y comportamiento del servidor remoto.

## 7. Concurrencia y despacho

El sistema debe permitir múltiples workers ejecutando solicitudes simultáneamente.

Sin embargo, no todos los destinos deben recibir el mismo nivel de concurrencia.

Se deben implementar límites independientes:

- Concurrencia global.
- Concurrencia por hostname.
- Límite configurable de solicitudes simultáneas.
- Control de trabajos pendientes.
- Control de solicitudes en ejecución.

El scheduler debe evitar que un dominio monopolice todos los workers disponibles.

La selección de trabajos debe ser segura ante múltiples workers y múltiples instancias de Dispatch.

Los workers reclaman trabajos mediante `ClaimJob` a través de Raft, de modo que solo uno puede obtener una concesión válida para cada trabajo (ver `GUIA.md`).

## 8. Reintentos

Los reintentos deben ser gestionados por Dispatch y no por los clientes que originan las solicitudes.

Se debe implementar:

- Número máximo de intentos.
- Backoff exponencial.
- Jitter.
- Tiempo máximo de ejecución.
- Programación del próximo intento.
- Clasificación de errores recuperables y permanentes.

Ejemplos de situaciones recuperables:

- Timeout.
- Errores de conexión.
- HTTP 429.
- HTTP 502.
- HTTP 503.
- HTTP 504.

Los errores permanentes, como determinados errores 4xx, no deberían reintentarse automáticamente.

El comportamiento debe ser configurable.

Las solicitudes no idempotentes requieren especial cuidado: un fallo de conexión no demuestra que el servidor remoto no haya ejecutado la operación.

## 9. Seguridad

Aunque Dispatch no administrará usuarios ni autenticación, debe proteger su propia superficie de ejecución.

En particular:

- Validación de esquemas y URLs.
- Restricción de protocolos permitidos.
- Protección contra SSRF.
- Bloqueo de localhost y redes privadas por defecto.
- Protección frente a acceso a endpoints de metadata cloud.
- Validación de direcciones IP después de resolver DNS.
- Validación de cada destino después de redirects.
- Límites de tamaño para solicitudes y respuestas.
- Límites de tiempo de ejecución.
- Protección frente a agotamiento de recursos.

Las restricciones de destino deben aplicarse también al momento de establecer la conexión, evitando que una validación DNS inicial sea suficiente para permitir una conexión posterior a una dirección diferente.

Dispatch no debe convertirse accidentalmente en un proxy abierto que permita acceder a cualquier servicio de la infraestructura.

## 10. Métricas

La observabilidad debe ser sencilla y compatible con Prometheus.

Métricas iniciales sugeridas:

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

No se necesita una interfaz de administración propia.

Los logs deben permitir identificar una solicitud por su ID y reconstruir sus diferentes intentos.

## 11. Tecnología

| Tecnología | Responsabilidad |
|---|---|
| Go | Implementación principal |
| Gin | API HTTP |
| Raft (`hashicorp/raft`) | Consenso, log replicado y cola de trabajos |
| Almacenamiento embebido (por evaluar, p. ej. BoltDB) | Persistencia local de log y snapshots |
| net/http | Cliente HTTP |
| http.Transport | Pool de conexiones |
| Prometheus | Métricas |

No introducir PostgreSQL, Kafka, RabbitMQ, Redis o NATS: el cluster no tiene dependencias externas.

No introducir Spark en este componente.

Dispatch debe permanecer independiente de los motores de crawling, extracción e indexación.

## 12. Roadmap

El roadmap detallado está en `GUIA.md` (sección 13). Las decisiones de la Fase 0 están en `DECISIONES.md`.

- [x] Fase 0: decisiones y alineación de documentos.
- [x] Fase 1: modelo de trabajos, FSM y tabla de transiciones (`internal/fsm`).
- [ ] Fase 2: almacenamiento local, snapshots y recuperación.
- [ ] Fase 3: prototipo Raft de tres nodos con pruebas de fallos.
- [ ] Fase 4: integración de trabajos (creación, claim, leases, reintentos).
- [ ] Fase 5: ejecución HTTP, SSRF, límites de concurrencia por nodo y reintentos.
- [ ] Fase 6: operación del cluster, métricas, seguridad entre nodos y pruebas de carga.

## 13. Principios de diseño

- Mantener una responsabilidad clara y acotada.
- Priorizar persistencia y confiabilidad.
- Evitar infraestructura distribuida innecesaria.
- Reutilizar conexiones HTTP.
- Mantener el procesamiento desacoplado de la recepción.
- Diseñar para concurrencia desde el principio.
- No garantizar semánticas que el protocolo HTTP no permite garantizar.
- Mantener el componente independiente de Atlas Core.

## Estado del proyecto

Atlas Dispatch es un componente en etapa de diseño.

Las funcionalidades descritas representan el alcance previsto y no deben interpretarse como funcionalidades ya implementadas.

El objetivo inicial es construir un proxy reverso asíncrono, persistente y eficiente, que pueda recibir solicitudes HTTP y ejecutarlas de forma controlada en segundo plano.

---

**OnnaSoft — Dispatch**