package cluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
	"github.com/onnasoft/dispatch/internal/pki"
	"github.com/onnasoft/dispatch/internal/requests"
	"github.com/onnasoft/dispatch/internal/storage"
)

// hopHeader marca una petición reenviada por un follower. El líder que la recibe
// no la reenvía de nuevo, así que no hay bucles entre nodos.
const hopHeader = "X-Dispatch-Hop"

var errNoReplicationQuorum = errors.New("no se replicó el payload a una mayoría")

// APIOptions configura la API HTTP de un nodo.
type APIOptions struct {
	Self    raft.ServerID
	Peers   map[raft.ServerID]string // dirección HTTP de cada miembro, incluido este nodo
	Timeout time.Duration            // tiempo máximo para confirmar una escritura
	MaxBody int64                    // tamaño máximo del payload de una petición (por defecto 1 MiB)
	// MaxPending limita los trabajos pendientes del cluster (por defecto 10 000).
	// Al alcanzarlo, POST responde 503 con Retry-After.
	MaxPending int
	// ReadWait es el tiempo máximo que una consulta con token espera a que el nodo
	// aplique el índice pedido (por defecto 500 ms). Pasado ese tiempo, reenvía al
	// líder, o responde 503 si el propio nodo es el líder.
	ReadWait time.Duration
	// Client hace las peticiones a los peers. Debe presentar el certificado del
	// nodo y verificar la CA del cluster (mTLS). Si es nil, usa las raíces del
	// sistema: no confía en la CA del cluster, así que los peers fallan cerrado.
	Client *http.Client
}

// API expone los endpoints de Dispatch sobre un nodo (README, sección 9).
type API struct {
	node   *Node
	opt    APIOptions
	client *http.Client
}

// NewAPI crea la API de un nodo.
func NewAPI(node *Node, opt APIOptions) *API {
	if opt.Timeout == 0 {
		opt.Timeout = 5 * time.Second
	}
	if opt.MaxBody == 0 {
		opt.MaxBody = 1 << 20
	}
	if opt.MaxPending == 0 {
		opt.MaxPending = 10_000
	}
	if opt.ReadWait == 0 {
		opt.ReadWait = 500 * time.Millisecond
	}
	client := opt.Client
	if client == nil {
		client = &http.Client{Timeout: opt.Timeout}
	}
	return &API{node: node, opt: opt, client: client}
}

// Handler devuelve el enrutador HTTP.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/requests", a.clientOnly(a.createRequest))
	mux.HandleFunc("GET /api/v1/requests/{id}", a.clientOnly(a.getRequest))
	mux.HandleFunc("GET /api/v1/requests/{id}/result", a.clientOnly(a.getResult))
	mux.HandleFunc("POST /api/v1/requests/{id}/cancel", a.clientOnly(a.cancelRequest))
	// Solo para los peers: exigen un certificado de la CA del cluster (mTLS).
	mux.HandleFunc("PUT /internal/blobs/{sha}", peerOnly(a.receiveBlob))
	mux.HandleFunc("GET /internal/blobs/{sha}", peerOnly(a.serveBlob))
	mux.HandleFunc("GET /internal/keyring", peerOnly(a.serveKeyring))
	mux.HandleFunc("GET /internal/status", peerOnly(a.status))
	mux.HandleFunc("PUT /internal/nodes/{id}/http", peerOnly(a.registerNode))
	mux.HandleFunc("GET /internal/members", a.adminOnly(a.listMembers))
	mux.HandleFunc("POST /internal/members", a.adminOnly(a.addMember))
	mux.HandleFunc("DELETE /internal/members/{id}", a.adminOnly(a.removeMember))
	mux.HandleFunc("POST /internal/certs/revocations", a.adminOnly(a.revokeCert))
	// Métricas: solo para quien tiene certificado de nodo (scrapers incluidos).
	mux.HandleFunc("GET /metrics", peerOnly(a.node.Metrics().Handler().ServeHTTP))
	return a.instrument(mux)
}

// statusRecorder guarda el código y los bytes de la respuesta para las métricas.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	n, err := s.ResponseWriter.Write(b)
	s.bytes += n
	return n, err
}

// instrument mide cada petición. La etiqueta de ruta es la plantilla del mux
// (p. ej. "GET /api/v1/requests/{id}"), nunca la URL real: así el número de
// series es fijo.
func (a *API) instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		route := "no_route"
		if r.Pattern != "" {
			route = r.Pattern
		}
		code := rec.status
		if code == 0 {
			code = http.StatusOK
		}
		m := a.node.Metrics()
		m.HTTPDuration.WithLabelValues(route, r.Method, fmt.Sprintf("%dxx", code/100)).Observe(time.Since(start).Seconds())
		m.HTTPResponseSize.WithLabelValues(route, r.Method).Observe(float64(rec.bytes))
	})
}

// peerOnly exige que la conexión tenga un certificado verificado por la CA del
// cluster. El handshake TLS ya lo comprobó; aquí se rechaza la conexión anónima.
func peerOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			writeError(w, http.StatusUnauthorized, "se requiere certificado de nodo")
			return
		}
		h(w, r)
	}
}

// MemberView es un miembro del cluster tal como lo ve Raft.
type MemberView struct {
	ID       string `json:"id"`
	Address  string `json:"address"`
	Suffrage string `json:"suffrage"`
}

// MemberRequest pide añadir un votante. La dirección es la de Raft del nodo.
type MemberRequest struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

// listMembers devuelve la configuración de Raft. Lectura local: puede ir por detrás.
func (a *API) listMembers(w http.ResponseWriter, r *http.Request) {
	ms, err := a.node.Members()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	out := make([]MemberView, 0, len(ms))
	for _, m := range ms {
		out = append(out, MemberView{ID: string(m.ID), Address: string(m.Address), Suffrage: m.Suffrage.String()})
	}
	writeJSON(w, http.StatusOK, out)
}

// addMember añade un votante. Solo el líder puede hacerlo; un follower responde
// 409 con la dirección del líder para que el operador reintente allí.
func (a *API) addMember(w http.ResponseWriter, r *http.Request) {
	var req MemberRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "cuerpo JSON inválido")
		return
	}
	if req.ID == "" || req.Address == "" {
		writeError(w, http.StatusBadRequest, "id y address son obligatorios")
		return
	}
	if err := a.node.AddVoter(raft.ServerID(req.ID), raft.ServerAddress(req.Address), a.opt.Timeout); err != nil {
		a.writeMembershipError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, req)
}

// removeMember quita un votante por su ID. Mismas reglas que addMember.
func (a *API) removeMember(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "id obligatorio")
		return
	}
	if err := a.node.RemoveVoter(raft.ServerID(id), a.opt.Timeout); err != nil {
		a.writeMembershipError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"id": id, "status": "removed"})
}

// writeMembershipError traduce los errores de membresía a códigos HTTP.
func (a *API) writeMembershipError(w http.ResponseWriter, err error) {
	var nl *NotLeaderError
	switch {
	case errors.As(err, &nl):
		w.Header().Set("X-Dispatch-Leader", string(nl.Leader))
		writeError(w, http.StatusConflict, "este nodo no es el líder: reintenta en el líder indicado")
	case errors.Is(err, ErrUnavailable):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

// clientOnly protege la API pública. Acepta certificados de cliente y de
// administrador no revocados. Sin certificado: 401. Un certificado de nodo, aunque
// sea de la misma CA, recibe 403: un nodo no es un cliente de la API. La API pública
// no pide certificado en el TLS, así que la comprobación vive aquí.
func (a *API) clientOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			writeError(w, http.StatusUnauthorized, "se requiere certificado de cliente")
			return
		}
		leaf := r.TLS.VerifiedChains[0][0]
		if !pki.IsClient(leaf) && !pki.IsAdmin(leaf) {
			// Un nodo solo llega a /api/v1 para reenviar una petición de cliente al líder.
			// Lo demuestra con su certificado de nodo (uso de servidor, que los de cliente
			// no llevan) y con la cabecera de salto, que debe ser su propio ID.
			if !isNodeCert(leaf) || r.Header.Get(hopHeader) != leaf.Subject.CommonName {
				writeError(w, http.StatusForbidden, "el certificado no es de cliente de la API")
				return
			}
		}
		if a.node.Machine().CertRevoked(pki.CertSerial(leaf)) {
			writeError(w, http.StatusForbidden, "certificado revocado")
			return
		}
		h(w, r)
	}
}

// isNodeCert dice si el certificado es de nodo: lleva el uso de servidor, que los
// certificados de cliente y de administrador no llevan.
func isNodeCert(c *x509.Certificate) bool {
	for _, u := range c.ExtKeyUsage {
		if u == x509.ExtKeyUsageServerAuth {
			return true
		}
	}
	return false
}

// adminOnly exige un certificado de administrador no revocado. Un certificado de
// nodo, aunque sea de la misma CA, recibe 403: cambiar la membresía no es un
// privilegio de nodo. La revocación se consulta en el estado local, así que un
// nodo atrasado puede aceptar un certificado hasta aplicar su revocación.
func (a *API) adminOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			writeError(w, http.StatusUnauthorized, "se requiere certificado de administrador")
			return
		}
		leaf := r.TLS.VerifiedChains[0][0]
		if !pki.IsAdmin(leaf) {
			writeError(w, http.StatusForbidden, "se requiere certificado de administrador")
			return
		}
		if a.node.Machine().CertRevoked(pki.CertSerial(leaf)) {
			writeError(w, http.StatusForbidden, "certificado de administrador revocado")
			return
		}
		h(w, r)
	}
}

// revokeCert revoca el serial de un certificado de administrador. Solo el líder
// propone; un follower responde 409 con el líder, como en la membresía.
func (a *API) revokeCert(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Serial string `json:"serial"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "cuerpo JSON inválido")
		return
	}
	serial, err := pki.NormalizeSerial(req.Serial)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := a.node.RevokeCert(serial, a.opt.Timeout); err != nil {
		a.writeMembershipError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"serial": serial, "status": "revoked"})
}

// serveKeyring devuelve el keyring de este nodo a un peer que lo ha perdido.
func (a *API) serveKeyring(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, a.node.Keyring())
}

// JobView es la representación pública de un trabajo.
type JobView struct {
	ID               string    `json:"id"`
	Status           string    `json:"status"`
	Attempts         int       `json:"attempts"`
	MaxAttempts      int       `json:"max_attempts"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
	AvailableAt      time.Time `json:"available_at"`
	LastError        string    `json:"last_error,omitempty"`
	ResultStatusCode int       `json:"result_status_code,omitempty"`
	HasResult        bool      `json:"has_result"`
}

// CreateResponse es la respuesta de POST /api/v1/requests.
type CreateResponse struct {
	ID      string `json:"id"`
	Created bool   `json:"created"`
}

// StatusResponse es el estado local de un nodo. Digest es el hash del estado
// completo: dos nodos con el mismo digest están convergidos.
type StatusResponse struct {
	Self   string            `json:"self"`
	Role   string            `json:"role"`
	Leader string            `json:"leader"`
	Jobs   int               `json:"jobs"`
	Digest string            `json:"digest"`
	Raft   map[string]string `json:"raft"`
	// HTTPAddrs son las direcciones HTTP registradas en el log, por ID de miembro.
	HTTPAddrs map[string]string `json:"http_addrs"`
}

func (a *API) createRequest(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, a.opt.MaxBody+64<<10))
	if err != nil {
		writeTooLargeOr(w, err)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key != "" {
		if err := requests.ValidateIdempotencyKey(key); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	p, err := requests.Parse(raw, a.opt.MaxBody)
	if errors.Is(err, requests.ErrTooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, err.Error())
		return
	}
	var ve *requests.Error
	if errors.As(err, &ve) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": ve.Message, "field": ve.Field})
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if !a.node.IsLeader() {
		a.forward(w, r, http.MethodPost, "/api/v1/requests", raw)
		return
	}

	// Orden del README (sección 7): blob local con fsync, réplicas a mayoría,
	// y solo después CreateJob en el log. El 202 sale cuando el comando se confirma.
	if err := a.node.Blobs().PutVerified(p.SHA256, p.Blob); err != nil {
		writeError(w, http.StatusInternalServerError, "no se pudo guardar el payload")
		return
	}
	if err := a.replicate(r.Context(), p.SHA256, p.Blob); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	now := time.Now().UTC()
	cmd := fsm.CreateJob{
		JobID:       requests.NewID(now),
		At:          now,
		MaxAttempts: p.MaxAttempts,
		Request:     fsm.PayloadRef{SHA256: p.SHA256, Size: p.Size},
		MaxPending:  a.opt.MaxPending,
	}
	if key != "" {
		cmd.IdempotencyKey = key
		cmd.Fingerprint = p.Fingerprint
	}
	res, idx, err := a.node.ProposeIndex(cmd, a.opt.Timeout)
	switch {
	case err == nil:
		code := http.StatusAccepted
		if !res.Created {
			code = http.StatusOK // replay de una Idempotency-Key existente (D-07)
		} else {
			a.node.Metrics().RequestsReceived.Inc()
		}
		w.Header().Set(IndexHeader, strconv.FormatUint(idx, 10))
		writeJSON(w, code, CreateResponse{ID: res.JobID, Created: res.Created})
	case errors.Is(err, ErrNotLeader):
		a.forward(w, r, http.MethodPost, "/api/v1/requests", raw)
	case errors.Is(err, ErrUnavailable):
		writeError(w, http.StatusServiceUnavailable, "sin quórum o sin líder")
	case errors.Is(err, fsm.ErrIdempotencyConflict):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, fsm.ErrQueueFull):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "cola llena, reintenta más tarde")
	case errors.Is(err, fsm.ErrInvalidCommand):
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

// voters devuelve la dirección HTTP de cada votante que se conoce y el número total
// de votantes. La dirección sale del log (RegisterMember) y, si aún no está
// registrada, de la semilla -peers. Un votante sin dirección cuenta para el quórum
// aunque no se le pueda llamar.
func (a *API) voters() (map[raft.ServerID]string, int) {
	ms, err := a.node.Members()
	if err != nil {
		return a.opt.Peers, len(a.opt.Peers)
	}
	fromLog := a.node.Machine().HTTPAddrs()
	addrs := make(map[raft.ServerID]string, len(ms))
	for _, m := range ms {
		if m.Suffrage != raft.Voter {
			continue
		}
		if addr, ok := fromLog[string(m.ID)]; ok {
			addrs[m.ID] = addr
		} else if addr, ok := a.opt.Peers[m.ID]; ok {
			addrs[m.ID] = addr
		}
	}
	total := 0
	for _, m := range ms {
		if m.Suffrage == raft.Voter {
			total++
		}
	}
	return addrs, total
}

// addrOf devuelve la dirección HTTP de un miembro, primero desde el log y después
// desde la semilla.
func (a *API) addrOf(id raft.ServerID) (string, bool) {
	if addr, ok := a.node.Machine().HTTPAddrs()[string(id)]; ok {
		return addr, true
	}
	addr, ok := a.opt.Peers[id]
	return addr, ok
}

// registerNode fija la dirección HTTP de un nodo. Solo puede registrarse el propio
// nodo: el certificado debe tener como nombre común el ID de la ruta.
func (a *API) registerNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	leaf := r.TLS.VerifiedChains[0][0]
	if leaf.Subject.CommonName != id {
		writeError(w, http.StatusForbidden, "el certificado no pertenece a ese nodo")
		return
	}
	var req struct {
		Address string `json:"address"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&req); err != nil || req.Address == "" {
		writeError(w, http.StatusBadRequest, "se espera {\"address\": \"host:puerto\"}")
		return
	}
	if err := a.node.RegisterMember(id, req.Address, a.opt.Timeout); err != nil {
		a.writeMembershipError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"id": id, "address": req.Address})
}

// replicate envía el blob a los votantes y espera a que una mayoría lo tenga. Este
// nodo cuenta como una réplica, así que basta con la mitad de los votantes menos uno.
func (a *API) replicate(ctx context.Context, sha string, blob []byte) error {
	addrs, total := a.voters()
	var peers []string
	for id, addr := range addrs {
		if id != a.opt.Self {
			peers = append(peers, addr)
		}
	}
	need := total/2 + 1 - 1
	if need <= 0 {
		return nil
	}
	// Las PUT de réplica no se cancelan al alcanzar el quórum ni al irse el cliente.
	// Cancelar una PUT que ya recibió respuesta puede cerrar una conexión que el
	// transporte ya entregó a otra petición, que entonces falla con "context canceled"
	// aunque su contexto esté vivo. Las réplicas terminan solas, acotadas por
	// a.opt.Timeout, y el timer libera el contexto.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.opt.Timeout)
	go func() {
		<-ctx.Done()
		cancel()
	}()

	ch := make(chan error, len(peers))
	for _, addr := range peers {
		go func(addr string) { ch <- a.sendBlob(ctx, addr, sha, blob) }(addr)
	}
	acks := 0
	for range peers {
		err := <-ch
		if err == nil {
			acks++
			if acks >= need {
				return nil
			}
			continue
		}
		// Sin esto, el 503 no dice qué peer falló ni por qué.
		a.node.log.Warn("réplica de blob fallida", "sha", sha, "err", err)
	}
	return errNoReplicationQuorum
}

func (a *API) sendBlob(ctx context.Context, addr, sha string, blob []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "https://"+addr+"/internal/blobs/"+sha, bytes.NewReader(blob))
	if err != nil {
		return err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("peer %s respondió %d", addr, resp.StatusCode)
	}
	return nil
}

// receiveBlob guarda un blob enviado por otro nodo, tras verificar su checksum.
func (a *API) receiveBlob(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("sha")
	if !storage.ValidSHA(sha) {
		writeError(w, http.StatusBadRequest, "SHA-256 inválido")
		return
	}
	// El envelope codifica el payload en base64: su tamaño puede ser mayor que MaxBody.
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2*a.opt.MaxBody+64<<10))
	if err != nil {
		writeTooLargeOr(w, err)
		return
	}
	switch err := a.node.Blobs().PutVerified(sha, data); {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, storage.ErrChecksumMismatch):
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

// forward reenvía la petición al líder conocido (D-02). Un solo salto: si ya
// viene reenviada o no hay líder, responde 503.
func (a *API) forward(w http.ResponseWriter, r *http.Request, method, path string, body []byte) {
	if r.Header.Get(hopHeader) != "" {
		writeError(w, http.StatusServiceUnavailable, "el líder cambió durante el reenvío")
		return
	}
	leader := a.node.LeaderID()
	addr, ok := a.addrOf(leader)
	if leader == "" || !ok {
		writeError(w, http.StatusServiceUnavailable, "sin líder conocido")
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), method, "https://"+addr+path, bytes.NewReader(body))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(hopHeader, string(a.opt.Self))
	if key := r.Header.Get("Idempotency-Key"); key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := a.client.Do(req)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "el líder no responde")
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	if idx := resp.Header.Get(IndexHeader); idx != "" {
		w.Header().Set(IndexHeader, idx)
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

// IndexHeader lleva en la respuesta de POST el índice del log donde quedó el
// trabajo. MinIndexHeader lo devuelve el cliente en su GET para leer su propia
// escritura (token de consistencia).
const (
	IndexHeader    = "X-Dispatch-Index"
	MinIndexHeader = "X-Dispatch-Min-Index"
)

// getRequest consulta un trabajo. Hay dos caminos:
//   - Con X-Dispatch-Min-Index: espera hasta ReadWait a aplicar ese índice. Si no
//     llega, reenvía al líder (o responde 503 si este nodo ya es el líder). La
//     respuesta es exacta: el trabajo tiene que existir en cuanto se aplica ese índice.
//   - Sin cabecera: si el nodo va atrasado respecto a su commit conocido, espera a
//     ponerse al día, con el mismo límite. Si el trabajo sigue sin aparecer, 404.
//     Un follower puede no conocer aún el commit más reciente del líder, y en ese
//     caso puede responder 404 aunque el trabajo exista. Solo el token lo cubre.
func (a *API) getRequest(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if raw := r.Header.Get(MinIndexHeader); raw != "" {
		min, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, MinIndexHeader+" debe ser un entero sin signo")
			return
		}
		if err := a.waitApplied(r, min); err != nil {
			if a.node.IsLeader() {
				w.Header().Set("Retry-After", "1")
				writeError(w, http.StatusServiceUnavailable, "el nodo aún no ha aplicado el índice pedido")
				return
			}
			a.forward(w, r, http.MethodGet, "/api/v1/requests/"+url.PathEscape(id), nil)
			return
		}
	} else if _, ok := a.node.Machine().Get(id); !ok {
		// Si el nodo va atrasado, espera a su commit conocido. Si ya está al día,
		// vuelve al instante. Si expira, la búsqueda siguiente responde 404.
		a.waitApplied(r, a.node.CommitIndex())
	}
	job, ok := a.node.Machine().Get(id)
	if !ok {
		writeError(w, http.StatusNotFound, "trabajo no encontrado")
		return
	}
	writeJSON(w, http.StatusOK, JobView{
		ID:               job.ID,
		Status:           string(job.Status),
		Attempts:         job.Attempts,
		MaxAttempts:      job.MaxAttempts,
		CreatedAt:        job.CreatedAt,
		UpdatedAt:        job.UpdatedAt,
		AvailableAt:      job.AvailableAt,
		LastError:        job.LastError,
		ResultStatusCode: job.ResultStatusCode,
		HasResult:        job.Result != nil,
	})
}

func (a *API) getResult(w http.ResponseWriter, r *http.Request) {
	job, ok := a.node.Machine().Get(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, "trabajo no encontrado")
		return
	}
	if job.Result == nil {
		writeError(w, http.StatusNotFound, "el trabajo aún no tiene resultado")
		return
	}
	data, err := a.node.Blobs().Get(job.Result.SHA256)
	if errors.Is(err, storage.ErrBlobNotFound) {
		// El resultado lo guardó el nodo que ejecutó. Se pide a los peers y se
		// guarda localmente, para que la siguiente lectura no salga del nodo.
		data, err = a.fetchResult(r.Context(), job.Result.SHA256)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "resultado no disponible en este nodo ni en los peers")
			return
		}
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Result-Status", strconv.Itoa(job.ResultStatusCode))
	w.Write(data)
}

func (a *API) cancelRequest(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !a.node.IsLeader() {
		a.forward(w, r, http.MethodPost, "/api/v1/requests/"+url.PathEscape(id)+"/cancel", nil)
		return
	}
	_, err := a.node.Propose(fsm.CancelJob{JobID: id, At: time.Now().UTC()}, a.opt.Timeout)
	switch {
	case err == nil:
		writeJSON(w, http.StatusAccepted, map[string]string{"id": id, "status": string(fsm.StatusCancelled)})
	case errors.Is(err, fsm.ErrNotFound):
		writeError(w, http.StatusNotFound, "trabajo no encontrado")
	case errors.Is(err, fsm.ErrInvalidTransition):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, ErrNotLeader):
		a.forward(w, r, http.MethodPost, "/api/v1/requests/"+url.PathEscape(id)+"/cancel", nil)
	case errors.Is(err, ErrUnavailable):
		writeError(w, http.StatusServiceUnavailable, "sin quórum o sin líder")
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

func (a *API) status(w http.ResponseWriter, r *http.Request) {
	b, err := a.node.Machine().Encode()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	sum := sha256.Sum256(b)
	role := "follower"
	if a.node.IsLeader() {
		role = "leader"
	}
	writeJSON(w, http.StatusOK, StatusResponse{
		Self:      string(a.opt.Self),
		Role:      role,
		Leader:    string(a.node.LeaderID()),
		Jobs:      a.node.Machine().Len(),
		Digest:    hex.EncodeToString(sum[:]),
		Raft:      a.node.Stats(),
		HTTPAddrs: a.node.Machine().HTTPAddrs(),
	})
}

// writeTooLargeOr responde 413 si el error es de tamaño, o 400 en otro caso.
func writeTooLargeOr(w http.ResponseWriter, err error) {
	var mbe *http.MaxBytesError
	if errors.As(err, &mbe) {
		writeError(w, http.StatusRequestEntityTooLarge, "cuerpo demasiado grande")
		return
	}
	writeError(w, http.StatusBadRequest, "cuerpo ilegible")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// serveBlob devuelve un blob de este nodo, para que otro nodo lo pida.
func (a *API) serveBlob(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("sha")
	if !storage.ValidSHA(sha) {
		writeError(w, http.StatusBadRequest, "SHA-256 inválido")
		return
	}
	data, err := a.node.Blobs().Get(sha)
	if errors.Is(err, storage.ErrBlobNotFound) {
		writeError(w, http.StatusNotFound, "blob no encontrado")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(data)
}

// fetchResult pide un resultado a los peers y lo guarda localmente si llega.
func (a *API) fetchResult(ctx context.Context, sha string) ([]byte, error) {
	addrs, _ := a.voters()
	data, err := FetchBlob(ctx, a.client, addrs, a.opt.Self, sha)
	if err != nil {
		return nil, err
	}
	if err := a.node.Blobs().PutVerified(sha, data); err != nil {
		return nil, err
	}
	return data, nil
}

// waitApplied espera hasta ReadWait a que el nodo aplique el índice idx. Una
// petición cancelada por el cliente también corta la espera.
func (a *API) waitApplied(r *http.Request, idx uint64) error {
	ctx, cancel := context.WithTimeout(r.Context(), a.opt.ReadWait)
	defer cancel()
	return a.node.WaitApplied(ctx, idx)
}
