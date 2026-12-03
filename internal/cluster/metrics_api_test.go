package cluster

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

// TestMetricsReflectAcceptedJobsAndStayLowCardinality: tras aceptar trabajos,
// /metrics cuenta los recibidos, usa plantillas de ruta como etiqueta y no
// expone IDs de trabajo ni URLs.
func TestMetricsReflectAcceptedJobsAndStayLowCardinality(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, _ := ac.leader()
	code, id := ac.create(lid, validBody("metrics-1"), nil)
	if code != http.StatusAccepted {
		t.Fatalf("POST: %d", code)
	}
	ac.create(lid, validBody("metrics-2"), nil)

	// El contador es local: se confirma en el líder.
	resp, err := ac.clients[lid].Get("https://" + ac.peers[lid] + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	body := string(b)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics: %d", resp.StatusCode)
	}
	if !strings.Contains(body, "dispatch_requests_received_total 2") {
		t.Fatalf("falta el contador de trabajos recibidos:\n%s", firstLines(body, 30))
	}
	if !strings.Contains(body, `route="POST /api/v1/requests"`) {
		t.Fatal("falta la etiqueta de ruta por plantilla")
	}
	if strings.Contains(body, id) || strings.Contains(body, "example.com") {
		t.Fatal("las métricas exponen un ID de trabajo o una URL")
	}
	if !strings.Contains(body, "dispatch_raft_is_leader 1") {
		t.Fatal("el líder debe reportar dispatch_raft_is_leader 1")
	}

	// Sin certificado de nodo, /metrics no responde.
	anon := anonymousClient(ac.ca)
	r2, err := anon.Get("https://" + ac.peers[lid] + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	r2.Body.Close()
	if r2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("/metrics sin certificado: %d; se esperaba 401", r2.StatusCode)
	}
}

func firstLines(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) > n {
		lines = lines[:n]
	}
	return strings.Join(lines, "\n")
}
