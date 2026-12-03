package execution

import (
	"net"
	"net/http"
	"time"
)

// TransportOptions configura el http.Transport compartido del proceso
// (README, sección 10). Los ceros usan valores por defecto.
type TransportOptions struct {
	MaxConnsPerHost       int           // conexiones por host
	MaxIdle               int           // conexiones idle totales
	MaxIdlePerHost        int           // conexiones idle por host
	IdleTimeout           time.Duration // permanencia máxima de una conexión idle
	DialTimeout           time.Duration // tiempo máximo para conectar
	TLSHandshakeTimeout   time.Duration
	ResponseHeaderTimeout time.Duration // espera máxima por las cabeceras de respuesta
	Policy                Policy        // validación SSRF de cada conexión
	// Resolver resuelve los nombres de host. Nil usa el del sistema. Las pruebas
	// lo apuntan a un servidor DNS controlado para simular el cambio de DNS.
	Resolver *net.Resolver
}

func (o TransportOptions) withDefaults() TransportOptions {
	if o.MaxConnsPerHost == 0 {
		o.MaxConnsPerHost = 32
	}
	if o.MaxIdle == 0 {
		o.MaxIdle = 128
	}
	if o.MaxIdlePerHost == 0 {
		o.MaxIdlePerHost = 16
	}
	if o.IdleTimeout == 0 {
		o.IdleTimeout = 90 * time.Second
	}
	if o.DialTimeout == 0 {
		o.DialTimeout = 10 * time.Second
	}
	if o.TLSHandshakeTimeout == 0 {
		o.TLSHandshakeTimeout = 10 * time.Second
	}
	if o.ResponseHeaderTimeout == 0 {
		o.ResponseHeaderTimeout = 30 * time.Second
	}
	return o
}

// newTransport crea el transporte. Proxy es nil a propósito: un proxy del
// entorno haría las conexiones a un destino que el dialer no ve.
func newTransport(o TransportOptions) *http.Transport {
	o = o.withDefaults()
	d := &net.Dialer{
		Timeout:   o.DialTimeout,
		KeepAlive: 30 * time.Second,
		Control:   o.Policy.Control,
		Resolver:  o.Resolver,
	}
	return &http.Transport{
		Proxy:                 nil,
		DialContext:           d.DialContext,
		ForceAttemptHTTP2:     true,
		MaxConnsPerHost:       o.MaxConnsPerHost,
		MaxIdleConns:          o.MaxIdle,
		MaxIdleConnsPerHost:   o.MaxIdlePerHost,
		IdleConnTimeout:       o.IdleTimeout,
		TLSHandshakeTimeout:   o.TLSHandshakeTimeout,
		ResponseHeaderTimeout: o.ResponseHeaderTimeout,
	}
}
