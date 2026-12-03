// Package metrics expone las métricas de Dispatch en formato Prometheus (README,
// sección 13). Las etiquetas son fijas: nunca llevan IDs de trabajo, URLs ni cuerpos.
//
// Los contadores son locales a cada nodo y empiezan a contar al arrancar. Los
// gauges de estado (pendientes, en proceso, líder, bytes de blobs) se calculan
// en cada consulta a partir del estado replicado o del disco.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// State es lo que las métricas necesitan del nodo en cada consulta.
type State interface {
	Pending() int
	Processing() int
	IsLeader() bool
	BlobBytes() int64
}

// Set agrupa todas las métricas de un nodo.
type Set struct {
	reg *prometheus.Registry

	RequestsReceived  prometheus.Counter
	RequestsCompleted prometheus.Counter
	RequestsFailed    prometheus.Counter
	RequestsRetried   prometheus.Counter

	HTTPDuration     *prometheus.HistogramVec // route, method, code_class
	HTTPResponseSize *prometheus.HistogramVec // route, method
	QueueLatency     prometheus.Histogram
	CommitLatency    prometheus.Histogram
	ActiveWorkers    prometheus.Gauge
	ActiveConns      prometheus.Gauge
}

// New crea el conjunto de métricas con su registro propio. Se llama una vez por
// nodo; el estado se conecta después con Attach.
func New() *Set {
	reg := prometheus.NewRegistry()
	f := promauto(reg)
	s := &Set{reg: reg}
	s.RequestsReceived = f.counter("dispatch_requests_received_total", "Trabajos aceptados por este nodo desde su arranque.")
	s.RequestsCompleted = f.counter("dispatch_requests_completed_total", "Trabajos completados con éxito por este nodo.")
	s.RequestsFailed = f.counter("dispatch_requests_failed_total", "Trabajos marcados como fallidos por este nodo.")
	s.RequestsRetried = f.counter("dispatch_requests_retried_total", "Reintentos programados por este nodo.")
	s.HTTPDuration = f.histVec("dispatch_http_request_duration_seconds", "Duración de las peticiones a la API.",
		[]string{"route", "method", "code_class"}, prometheus.DefBuckets)
	s.HTTPResponseSize = f.histVec("dispatch_http_response_size_bytes", "Tamaño de las respuestas de la API.",
		[]string{"route", "method"}, prometheus.ExponentialBuckets(64, 4, 8))
	s.QueueLatency = f.hist("dispatch_queue_latency_seconds", "Tiempo entre la disponibilidad de un trabajo y su reclamo.",
		[]float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 30})
	s.CommitLatency = f.hist("dispatch_raft_commit_latency_seconds", "Tiempo hasta confirmar un comando en raft.",
		[]float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 5})
	s.ActiveWorkers = f.gauge("dispatch_active_workers", "Ejecuciones en curso en este nodo.")
	s.ActiveConns = f.gauge("dispatch_active_connections", "Conexiones HTTP abiertas hacia la API de este nodo.")
	return s
}

// Attach conecta los gauges de estado con el nodo.
func (s *Set) Attach(st State) {
	s.reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "dispatch_requests_pending", Help: "Trabajos pendientes en el estado replicado."},
			func() float64 { return float64(st.Pending()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "dispatch_requests_processing", Help: "Trabajos en proceso en el estado replicado."},
			func() float64 { return float64(st.Processing()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "dispatch_raft_is_leader", Help: "1 si este nodo es el líder."},
			func() float64 {
				if st.IsLeader() {
					return 1
				}
				return 0
			}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "dispatch_blob_storage_bytes", Help: "Bytes cifrados de blobs en disco."},
			func() float64 { return float64(st.BlobBytes()) }),
	)
}

// Handler sirve GET /metrics.
func (s *Set) Handler() http.Handler {
	return promhttp.HandlerFor(s.reg, promhttp.HandlerOpts{})
}

// Registry devuelve el registro, para pruebas.
func (s *Set) Registry() *prometheus.Registry { return s.reg }

type factory struct{ reg *prometheus.Registry }

func promauto(reg *prometheus.Registry) factory { return factory{reg} }

func (f factory) counter(name, help string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
	f.reg.MustRegister(c)
	return c
}

func (f factory) gauge(name, help string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
	f.reg.MustRegister(g)
	return g
}

func (f factory) hist(name, help string, buckets []float64) prometheus.Histogram {
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets})
	f.reg.MustRegister(h)
	return h
}

func (f factory) histVec(name, help string, labels []string, buckets []float64) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets}, labels)
	f.reg.MustRegister(h)
	return h
}
