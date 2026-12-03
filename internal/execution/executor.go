package execution

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/onnasoft/dispatch/internal/cluster"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/requests"
	"github.com/onnasoft/dispatch/internal/storage"
)

// ExecutorOptions configura el ejecutor HTTP.
type ExecutorOptions struct {
	Transport      TransportOptions
	AttemptTimeout time.Duration // tiempo máximo por intento (por defecto 30 s)
	MaxResponse    int64         // tamaño máximo de la respuesta (por defecto 1 MiB)
	MaxRedirects   int           // redirecciones seguidas (por defecto 5)
	// Fetch pide un blob que no está en este nodo, por ejemplo a los peers. Si es
	// nil, un blob ausente es un error recuperable.
	Fetch func(ctx context.Context, sha string) ([]byte, error)
}

func (o ExecutorOptions) withDefaults() ExecutorOptions {
	if o.AttemptTimeout == 0 {
		o.AttemptTimeout = 30 * time.Second
	}
	if o.MaxResponse == 0 {
		o.MaxResponse = 1 << 20
	}
	if o.MaxRedirects == 0 {
		o.MaxRedirects = 5
	}
	return o
}

var errTooManyRedirects = errors.New("demasiadas redirecciones")

// Executor ejecuta la petición de un trabajo y clasifica el resultado (D-08).
// Implementa cluster.Executor.
type Executor struct {
	blobs  *storage.Blobs
	client *http.Client
	opt    ExecutorOptions
}

// NewExecutor crea el ejecutor. El transporte se crea aquí y se comparte entre
// todos los intentos del proceso.
func NewExecutor(blobs *storage.Blobs, opt ExecutorOptions) *Executor {
	opt = opt.withDefaults()
	client := &http.Client{
		Transport: newTransport(opt.Transport),
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= opt.MaxRedirects {
				return errTooManyRedirects
			}
			// Cada redirección vuelve a pasar por Control en el dialer (D-11).
			return nil
		},
	}
	return &Executor{blobs: blobs, client: client, opt: opt}
}

// Execute envía la petición del trabajo. Devuelve un cluster.Result con la
// clasificación de D-08:
//   - 2xx: éxito, la respuesta se guarda como resultado.
//   - 408, 429, 500, 502, 503, 504: recuperable, si el método lo permite.
//   - Otro 4xx, 3xx sin seguir, 501, 505 y resto de 5xx: fallo definitivo; la
//     respuesta se guarda como resultado.
//   - Error de transporte: recuperable solo si el método lo permite.
//   - Destino no permitido o respuesta demasiado grande: fallo definitivo.
//   - Error de Dispatch (blob ausente o corrupto): recuperable, sin consumir resultado.
func (e *Executor) Execute(ctx context.Context, job fsm.Job) cluster.Result {
	sha := job.Request.SHA256
	blob, err := e.blobs.Get(sha)
	if errors.Is(err, storage.ErrBlobNotFound) && e.opt.Fetch != nil {
		if data, ferr := e.opt.Fetch(ctx, sha); ferr == nil && e.blobs.PutVerified(sha, data) == nil {
			blob, err = data, nil
		}
	}
	if err != nil {
		return cluster.Result{Err: "payload de petición no disponible en este nodo", Retryable: true}
	}
	spec, err := requests.Decode(blob)
	if err != nil {
		return cluster.Result{Err: "payload de petición inválido"}
	}

	actx, cancel := context.WithTimeout(ctx, e.opt.AttemptTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(actx, spec.Method, spec.URL, bytes.NewReader(spec.Body))
	if err != nil {
		return cluster.Result{Err: "petición inválida"}
	}
	for _, h := range spec.Headers {
		req.Header.Add(h.Name, h.Value)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return e.transportFailure(ctx, actx, spec, err)
	}
	defer resp.Body.Close()

	// Se lee un byte más del límite para detectar la respuesta demasiado grande
	// sin cargarla entera en memoria.
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, e.opt.MaxResponse+1))
	code := resp.StatusCode
	switch {
	case readErr != nil:
		return cluster.Result{StatusCode: code, Err: "error leyendo la respuesta", Retryable: methodRetryable(spec)}
	case int64(len(body)) > e.opt.MaxResponse:
		return cluster.Result{StatusCode: code, Err: "respuesta demasiado grande"}
	case code >= 200 && code < 300:
		return cluster.Result{StatusCode: code, Body: body}
	case recoverableStatus(code):
		return cluster.Result{
			StatusCode: code,
			Body:       body,
			Err:        fmt.Sprintf("respuesta recuperable del destino: %d", code),
			Retryable:  methodRetryable(spec),
		}
	default:
		return cluster.Result{StatusCode: code, Body: body, Err: fmt.Sprintf("respuesta del destino: %d", code)}
	}
}

// transportFailure clasifica un error sin respuesta. Los mensajes no incluyen la
// URL ni la dirección IP: el error se guarda en el trabajo y es visible por API.
func (e *Executor) transportFailure(ctx, actx context.Context, spec *requests.Spec, err error) cluster.Result {
	switch {
	case ctx.Err() != nil:
		// El worker se para o el lease se perdió: el resultado se descarta.
		return cluster.Result{Err: "intento cancelado"}
	case errors.Is(err, ErrForbiddenDestination):
		return cluster.Result{Err: ErrForbiddenDestination.Error()}
	case errors.Is(err, errTooManyRedirects):
		return cluster.Result{Err: errTooManyRedirects.Error()}
	case errors.Is(actx.Err(), context.DeadlineExceeded):
		return cluster.Result{Err: "tiempo agotado", Retryable: methodRetryable(spec)}
	}
	var ne interface{ Timeout() bool }
	if errors.As(err, &ne) && ne.Timeout() {
		return cluster.Result{Err: "tiempo agotado", Retryable: methodRetryable(spec)}
	}
	return cluster.Result{Err: "error de conexión", Retryable: methodRetryable(spec)}
}

// recoverableStatus indica los códigos que pueden cambiar con el tiempo (D-08).
func recoverableStatus(code int) bool {
	switch code {
	case http.StatusRequestTimeout, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// methodRetryable indica si el método permite reintentar tras un fallo
// ambiguo. Los métodos idempotentes según RFC 9110 sí; POST y PATCH solo con
// retry_unsafe, porque un fallo de transporte no prueba que no se ejecutaron (D-08).
func methodRetryable(spec *requests.Spec) bool {
	switch spec.Method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete, http.MethodOptions:
		return true
	}
	return spec.RetryUnsafe
}
