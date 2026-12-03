package requests

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"
)

const maxBody = 1 << 20

func parse(t *testing.T, s string) *Parsed {
	t.Helper()
	p, err := Parse([]byte(s), maxBody)
	if err != nil {
		t.Fatalf("Parse(%s): %v", s, err)
	}
	return p
}

func TestParseCanonicalizesAndDefaults(t *testing.T) {
	p := parse(t, `{"method":"post","url":"https://example.com/hook","body":"hola"}`)
	if p.MaxAttempts != DefaultAttempts {
		t.Fatalf("MaxAttempts = %d; se esperaba %d", p.MaxAttempts, DefaultAttempts)
	}
	if !strings.Contains(string(p.Blob), `"method":"POST"`) {
		t.Fatalf("método no normalizado: %s", p.Blob)
	}
	if p.Fingerprint != p.SHA256 {
		t.Fatal("la huella debe coincidir con el checksum del blob canónico")
	}
}

func TestFingerprintIgnoresHeaderOrderAndCase(t *testing.T) {
	a := parse(t, `{"method":"PUT","url":"https://e.com/x","headers":{"Accept":"a","X-Id":"1"},"body":"b"}`)
	b := parse(t, `{"method":"put","url":"https://e.com/x","headers":{"x-id":"1","accept":"a"},"body":"b"}`)
	if a.SHA256 != b.SHA256 {
		t.Fatal("peticiones equivalentes con distinto orden o caja dan huellas distintas")
	}
}

func TestFingerprintChangesWithAnyField(t *testing.T) {
	base := `{"method":"POST","url":"https://e.com/x","headers":{"a":"1"},"body":"b","options":{"max_attempts":3}}`
	variants := []string{
		`{"method":"PUT","url":"https://e.com/x","headers":{"a":"1"},"body":"b","options":{"max_attempts":3}}`,
		`{"method":"POST","url":"https://e.com/y","headers":{"a":"1"},"body":"b","options":{"max_attempts":3}}`,
		`{"method":"POST","url":"https://e.com/x","headers":{"a":"2"},"body":"b","options":{"max_attempts":3}}`,
		`{"method":"POST","url":"https://e.com/x","headers":{"a":"1"},"body":"c","options":{"max_attempts":3}}`,
		`{"method":"POST","url":"https://e.com/x","headers":{"a":"1"},"body":"b","options":{"max_attempts":4}}`,
		`{"method":"POST","url":"https://e.com/x","headers":{"a":"1"},"body":"b","options":{"max_attempts":3,"retry_unsafe":true}}`,
	}
	ref := parse(t, base).SHA256
	for _, v := range variants {
		if parse(t, v).SHA256 == ref {
			t.Fatalf("huella igual para una petición distinta: %s", v)
		}
	}
}

func TestParseRejectsInvalidRequests(t *testing.T) {
	cases := map[string]string{
		"método":            `{"method":"CONNECT","url":"https://e.com"}`,
		"esquema":           `{"method":"GET","url":"ftp://e.com"}`,
		"sin host":          `{"method":"GET","url":"https:///x"}`,
		"credenciales":      `{"method":"GET","url":"https://u:p@e.com"}`,
		"fragmento":         `{"method":"GET","url":"https://e.com/#x"}`,
		"GET con cuerpo":    `{"method":"GET","url":"https://e.com","body":"x"}`,
		"cabecera host":     `{"method":"GET","url":"https://e.com","headers":{"Host":"x"}}`,
		"cabecera con CRLF": `{"method":"GET","url":"https://e.com","headers":{"a":"x\r\ny"}}`,
		"nombre inválido":   `{"method":"GET","url":"https://e.com","headers":{"a b":"x"}}`,
		"reintentos 0<":     `{"method":"GET","url":"https://e.com","options":{"max_attempts":-1}}`,
		"reintentos >max":   `{"method":"GET","url":"https://e.com","options":{"max_attempts":11}}`,
		"campo desconocido": `{"method":"GET","url":"https://e.com","extra":1}`,
		"JSON roto":         `{"method":`,
		"dos objetos":       `{"method":"GET","url":"https://e.com"} {}`,
	}
	for name, body := range cases {
		if _, err := Parse([]byte(body), maxBody); err == nil {
			t.Fatalf("%s: se aceptó una petición inválida", name)
		}
	}
}

func TestParseRejectsOversizedBody(t *testing.T) {
	big := strings.Repeat("x", 2000)
	_, err := Parse([]byte(`{"method":"POST","url":"https://e.com","body":"`+big+`"}`), 1000)
	var ve *Error
	if !errors.As(err, &ve) && !errors.Is(err, ErrTooLarge) {
		t.Fatalf("cuerpo grande: %v; se esperaba ErrTooLarge", err)
	}
}

func TestIdempotencyKeyValidation(t *testing.T) {
	if err := ValidateIdempotencyKey("abc-123"); err != nil {
		t.Fatalf("clave válida rechazada: %v", err)
	}
	for _, bad := range []string{"", "con espacio", strings.Repeat("k", MaxIdemKeyLength+1), "ñ"} {
		if ValidateIdempotencyKey(bad) == nil {
			t.Fatalf("clave inválida aceptada: %q", bad)
		}
	}
}

func TestNewIDIsUUIDv7(t *testing.T) {
	re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	at := time.Date(2026, 12, 2, 16, 0, 0, 0, time.UTC)
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := NewID(at)
		if !re.MatchString(id) {
			t.Fatalf("no es UUIDv7: %s", id)
		}
		if seen[id] {
			t.Fatalf("ID repetido: %s", id)
		}
		seen[id] = true
	}
	// Los primeros 48 bits codifican el instante en milisegundos (12 hex).
	want := fmt.Sprintf("%012x", at.UnixMilli())
	if got := NewID(at); got[:8]+got[9:13] != want {
		t.Fatalf("prefijo temporal %s; se esperaba %s", got[:8]+got[9:13], want)
	}
}

func TestDecodeRebuildsValidatedRequest(t *testing.T) {
	raw := []byte(`{"method":"put","url":"https://example.com/a?b=1","headers":{"X-Trace":"abc"},"body":"hola","options":{"retry_unsafe":true,"max_attempts":4}}`)
	p, err := Parse(raw, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	s, err := Decode(p.Blob)
	if err != nil {
		t.Fatal(err)
	}
	if s.Method != "PUT" || s.URL != "https://example.com/a?b=1" || string(s.Body) != "hola" {
		t.Fatalf("decodificado: %+v", s)
	}
	if len(s.Headers) != 1 || s.Headers[0].Name != "x-trace" || s.Headers[0].Value != "abc" {
		t.Fatalf("cabeceras: %+v", s.Headers)
	}
	if !s.RetryUnsafe || s.MaxAttempts != 4 {
		t.Fatalf("opciones: %+v", s)
	}
}

func TestDecodeRejectsForeignOrCorruptBlobs(t *testing.T) {
	bad := map[string]string{
		"JSON roto":           `{"method":`,
		"campo desconocido":   `{"method":"GET","url":"https://e.com","x":1}`,
		"método no permitido": `{"method":"CONNECT","url":"https://e.com","headers":null,"body":null,"max_attempts":1,"retry_unsafe":false}`,
	}
	for name, s := range bad {
		if _, err := Decode([]byte(s)); err == nil {
			t.Errorf("%s: debería rechazarse", name)
		}
	}
}
