package cluster

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// rawDo envía una petición con cabeceras y devuelve la respuesta completa.
func (ac *apiCluster) rawDo(via raft.ServerID, method, path, body string, headers map[string]string) (*http.Response, []byte) {
	ac.t.Helper()
	req, err := http.NewRequest(method, "https://"+ac.peers[via]+path, strings.NewReader(body))
	if err != nil {
		ac.t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := ac.clients[via].Do(req)
	if err != nil {
		ac.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

// TestTokenReadNeverMissesAfterPost: con el índice devuelto por el POST, la
// consulta en cualquier nodo ve el trabajo, aunque el nodo vaya atrasado.
func TestTokenReadNeverMissesAfterPost(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	ac.leader()
	for i := 0; i < 40; i++ {
		via := ac.ids[i%len(ac.ids)]
		resp, body := ac.rawDo(via, http.MethodPost, "/api/v1/requests", validBody(fmt.Sprintf("tok-%d", i)), nil)
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST: %d %s", resp.StatusCode, body)
		}
		idx := resp.Header.Get(IndexHeader)
		if _, err := strconv.ParseUint(idx, 10, 64); err != nil {
			t.Fatalf("el POST no devuelve índice válido: %q", idx)
		}
		var cr CreateResponse
		jsonUnmarshal(t, body, &cr)
		for _, reader := range ac.ids {
			r2, b2 := ac.rawDo(reader, http.MethodGet, "/api/v1/requests/"+cr.ID, "", map[string]string{MinIndexHeader: idx})
			if r2.StatusCode != http.StatusOK {
				t.Fatalf("GET con token en %s tras el POST %d: %d %s", reader, i, r2.StatusCode, b2)
			}
		}
	}
}

// TestUnknownJobWithoutTokenAnswersFast: un ID que no existe, sin token, no espera
// el tiempo de lectura cuando el nodo está al día.
func TestUnknownJobWithoutTokenAnswersFast(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	start := time.Now()
	resp, _ := ac.rawDo(lid, http.MethodGet, "/api/v1/requests/no-existe", "", nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("ID inexistente: %d; se esperaba 404", resp.StatusCode)
	}
	if d := time.Since(start); d > ac.apis[lid].opt.ReadWait/2 {
		t.Fatalf("un 404 al día tardó %s; no debe esperar", d)
	}
}

// TestInvalidMinIndexIsRejected: el índice debe ser un entero sin signo.
func TestInvalidMinIndexIsRejected(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	resp, _ := ac.rawDo(lid, http.MethodGet, "/api/v1/requests/x", "", map[string]string{MinIndexHeader: "abc"})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("índice inválido: %d; se esperaba 400", resp.StatusCode)
	}
}

// TestUnreachableIndexAnswers503WithinWait: un índice que nunca llega no se espera
// indefinidamente. El líder responde 503 con Retry-After tras ReadWait.
func TestUnreachableIndexAnswers503WithinWait(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	start := time.Now()
	resp, _ := ac.rawDo(lid, http.MethodGet, "/api/v1/requests/x", "", map[string]string{MinIndexHeader: "1000000000"})
	d := time.Since(start)
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("índice inalcanzable: %d; se esperaba 503 con Retry-After", resp.StatusCode)
	}
	if d < ac.apis[lid].opt.ReadWait || d > 3*ac.apis[lid].opt.ReadWait {
		t.Fatalf("la espera fue de %s; se esperaba cerca de %s", d, ac.apis[lid].opt.ReadWait)
	}
}

func jsonUnmarshal(t *testing.T, b []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatal(err)
	}
}
