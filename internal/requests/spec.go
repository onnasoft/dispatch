// Package requests valida y canonicaliza las peticiones HTTP que los clientes
// encargan a Dispatch. Es lógica pura: no toca red ni almacenamiento.
package requests

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/onnasoft/dispatch/internal/storage"
)

// Límites de la primera versión (README, secciones 10 y 11).
const (
	MaxURLLength     = 2048
	MaxHeaders       = 64
	MaxHeaderBytes   = 16 << 10
	MaxHeaderValue   = 4 << 10
	MaxIdemKeyLength = 255
	MaxAttemptsLimit = 10
	DefaultAttempts  = 3
)

// ErrTooLarge indica que el cuerpo de la petición supera el límite configurado.
var ErrTooLarge = errors.New("petición demasiado grande")

// Error es un fallo de validación con el campo que lo causa.
type Error struct {
	Field   string
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Field, e.Message) }

func invalid(field, format string, args ...any) error {
	return &Error{Field: field, Message: fmt.Sprintf(format, args...)}
}

// Input es el cuerpo JSON de POST /api/v1/requests.
type Input struct {
	Method  string            `json:"method"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
	Options Options           `json:"options,omitempty"`
}

// Options son las opciones de ejecución de la petición.
type Options struct {
	MaxAttempts int  `json:"max_attempts,omitempty"`
	RetryUnsafe bool `json:"retry_unsafe,omitempty"`
}

// envelope es la forma canónica que se guarda como blob. Sus campos y el orden
// de las cabeceras son fijos, así que dos peticiones equivalentes producen los
// mismos bytes y el mismo SHA-256.
type envelope struct {
	Method      string   `json:"method"`
	URL         string   `json:"url"`
	Headers     []header `json:"headers"`
	Body        []byte   `json:"body"`
	MaxAttempts int      `json:"max_attempts"`
	RetryUnsafe bool     `json:"retry_unsafe"`
}

type header struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Parsed es una petición validada y canonicalizada.
type Parsed struct {
	Blob        []byte // forma canónica: lo que se guarda como blob
	SHA256      string // checksum del blob, que referencia el trabajo
	Size        int64  // tamaño del blob
	Fingerprint string // huella canónica para Idempotency-Key (D-07)
	MaxAttempts int
}

var allowedMethods = map[string]bool{
	"GET": true, "HEAD": true, "POST": true, "PUT": true,
	"PATCH": true, "DELETE": true, "OPTIONS": true,
}

// forbiddenHeaders son cabeceras que gestiona el propio cliente HTTP de Dispatch.
var forbiddenHeaders = map[string]bool{
	"host": true, "content-length": true, "transfer-encoding": true,
	"connection": true, "keep-alive": true, "proxy-connection": true,
	"te": true, "trailer": true, "upgrade": true, "expect": true,
	"idempotency-key": true,
}

// Parse decodifica, valida y canonicaliza el cuerpo de una petición. maxBody
// limita el tamaño del payload, no del JSON completo.
func Parse(raw []byte, maxBody int64) (*Parsed, error) {
	if int64(len(raw)) > maxBody+64<<10 {
		return nil, ErrTooLarge
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var in Input
	if err := dec.Decode(&in); err != nil {
		return nil, invalid("cuerpo", "JSON inválido: %v", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, invalid("cuerpo", "contenido tras el objeto JSON")
	}
	return canonicalize(&in, maxBody)
}

func canonicalize(in *Input, maxBody int64) (*Parsed, error) {
	method := strings.ToUpper(in.Method)
	if !allowedMethods[method] {
		return nil, invalid("method", "método %q no permitido", in.Method)
	}

	if len(in.URL) == 0 || len(in.URL) > MaxURLLength {
		return nil, invalid("url", "longitud entre 1 y %d", MaxURLLength)
	}
	u, err := url.Parse(in.URL)
	if err != nil {
		return nil, invalid("url", "no se puede interpretar: %v", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, invalid("url", "solo http y https")
	}
	if u.Host == "" {
		return nil, invalid("url", "falta el host")
	}
	if u.User != nil {
		return nil, invalid("url", "no se admiten credenciales en la URL")
	}
	if u.Fragment != "" {
		return nil, invalid("url", "no se admiten fragmentos")
	}

	if int64(len(in.Body)) > maxBody {
		return nil, ErrTooLarge
	}
	if (method == "GET" || method == "HEAD") && in.Body != "" {
		return nil, invalid("body", "%s no admite cuerpo", method)
	}

	headers, err := canonicalHeaders(in.Headers)
	if err != nil {
		return nil, err
	}

	attempts := in.Options.MaxAttempts
	if attempts == 0 {
		attempts = DefaultAttempts
	}
	if attempts < 1 || attempts > MaxAttemptsLimit {
		return nil, invalid("options.max_attempts", "debe estar entre 1 y %d", MaxAttemptsLimit)
	}

	env := envelope{
		Method:      method,
		URL:         u.String(),
		Headers:     headers,
		Body:        []byte(in.Body),
		MaxAttempts: attempts,
		RetryUnsafe: in.Options.RetryUnsafe,
	}
	blob, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	sum := storage.Sum(blob)
	return &Parsed{
		Blob:        blob,
		SHA256:      sum,
		Size:        int64(len(blob)),
		Fingerprint: sum,
		MaxAttempts: attempts,
	}, nil
}

// canonicalHeaders valida las cabeceras y las devuelve ordenadas por nombre en
// minúsculas, porque los nombres HTTP no distinguen mayúsculas.
func canonicalHeaders(in map[string]string) ([]header, error) {
	if len(in) > MaxHeaders {
		return nil, invalid("headers", "más de %d cabeceras", MaxHeaders)
	}
	seen := map[string]bool{}
	var out []header
	total := 0
	for name, value := range in {
		lower := strings.ToLower(name)
		if !validToken(lower) {
			return nil, invalid("headers", "nombre de cabecera inválido %q", name)
		}
		if forbiddenHeaders[lower] {
			return nil, invalid("headers", "la cabecera %q no se puede fijar", name)
		}
		if seen[lower] {
			return nil, invalid("headers", "cabecera %q repetida", name)
		}
		seen[lower] = true
		if len(value) > MaxHeaderValue || strings.ContainsAny(value, "\r\n\x00") {
			return nil, invalid("headers", "valor inválido en %q", name)
		}
		total += len(lower) + len(value)
		out = append(out, header{Name: lower, Value: value})
	}
	if total > MaxHeaderBytes {
		return nil, invalid("headers", "más de %d bytes de cabeceras", MaxHeaderBytes)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// validToken comprueba que s sea un token HTTP (RFC 7230).
func validToken(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case strings.ContainsRune("!#$%&'*+-.^_`|~", c):
		default:
			return false
		}
	}
	return true
}

// ValidateIdempotencyKey comprueba el valor de la cabecera Idempotency-Key.
func ValidateIdempotencyKey(k string) error {
	if k == "" || len(k) > MaxIdemKeyLength {
		return invalid("Idempotency-Key", "longitud entre 1 y %d", MaxIdemKeyLength)
	}
	for _, c := range k {
		if c < 0x21 || c > 0x7e {
			return invalid("Idempotency-Key", "solo ASCII imprimible sin espacios")
		}
	}
	return nil
}

// NewID genera un identificador UUIDv7 (48 bits de milisegundos y 74 aleatorios).
// Lo genera el nodo receptor (D-05): la FSM nunca genera valores.
func NewID(now time.Time) string {
	var b [16]byte
	ms := uint64(now.UnixMilli())
	b[0], b[1], b[2], b[3], b[4], b[5] = byte(ms>>40), byte(ms>>32), byte(ms>>24), byte(ms>>16), byte(ms>>8), byte(ms)
	if _, err := rand.Read(b[6:]); err != nil {
		panic(fmt.Sprintf("requests: sin entropía: %v", err))
	}
	b[6] = (b[6] & 0x0f) | 0x70 // versión 7
	b[8] = (b[8] & 0x3f) | 0x80 // variante RFC 4122
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// Header es una cabecera ya validada, con el nombre en minúsculas.
type Header struct {
	Name  string
	Value string
}

// Spec es una petición decodificada desde su blob canónico. Es lo que el
// ejecutor envía.
type Spec struct {
	Method      string
	URL         string
	Headers     []Header
	Body        []byte
	MaxAttempts int
	RetryUnsafe bool
}

// Decode reconstruye la petición a partir de su blob canónico. Valida de nuevo
// el método y la URL, porque el blob puede venir de otro nodo.
func Decode(blob []byte) (*Spec, error) {
	dec := json.NewDecoder(bytes.NewReader(blob))
	dec.DisallowUnknownFields()
	var env envelope
	if err := dec.Decode(&env); err != nil {
		return nil, fmt.Errorf("blob de petición ilegible: %w", err)
	}
	if !allowedMethods[env.Method] {
		return nil, fmt.Errorf("método %q no permitido en el blob", env.Method)
	}
	if _, err := url.Parse(env.URL); err != nil {
		return nil, fmt.Errorf("URL no interpretable en el blob: %w", err)
	}
	s := &Spec{
		Method:      env.Method,
		URL:         env.URL,
		Body:        env.Body,
		MaxAttempts: env.MaxAttempts,
		RetryUnsafe: env.RetryUnsafe,
	}
	for _, h := range env.Headers {
		s.Headers = append(s.Headers, Header{Name: h.Name, Value: h.Value})
	}
	return s, nil
}
