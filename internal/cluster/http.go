package cluster

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/fsm"
)

// hopHeader marca una petición reenviada por un follower. El líder que la
// recibe no la reenvía de nuevo: así no hay bucles entre nodos.
const hopHeader = "X-Dispatch-Hop"

// API es una interfaz HTTP mínima sobre el nodo. Sirve para probar el cluster
// de punta a punta (reenvío al líder, 503 sin quórum, convergencia). La API v1
// definitiva está en la sección 9 del README.
type API struct {
	node    *Node
	self    raft.ServerID
	peers   map[raft.ServerID]string // dirección HTTP de cada miembro
	timeout time.Duration            // tiempo máximo para confirmar una escritura
	client  *http.Client
}

// NewAPI crea la API de un nodo. peers asigna a cada miembro su dirección HTTP
// ("host:puerto"), incluido este nodo.
func NewAPI(node *Node, self raft.ServerID, peers map[raft.ServerID]string, timeout time.Duration) *API {
	return &API{
		node:    node,
		self:    self,
		peers:   peers,
		timeout: timeout,
		client:  &http.Client{Timeout: timeout + 2*time.Second},
	}
}

// Handler devuelve el enrutador HTTP.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", a.createJob)
	mux.HandleFunc("GET /v1/jobs/{id}", a.getJob)
	mux.HandleFunc("GET /v1/status", a.status)
	return mux
}

type createRequest struct {
	ID          string `json:"id"`
	MaxAttempts int    `json:"max_attempts"`
}

type createResponse struct {
	ID string `json:"id"`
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
}

func (a *API) createJob(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "cuerpo ilegible")
		return
	}
	var req createRequest
	if err := json.Unmarshal(body, &req); err != nil || req.ID == "" {
		writeError(w, http.StatusBadRequest, "se requiere un JSON con id")
		return
	}
	if req.MaxAttempts == 0 {
		req.MaxAttempts = 3
	}
	if !a.node.IsLeader() {
		a.forward(w, r, body)
		return
	}

	sum := sha256.Sum256(body)
	cmd := fsm.CreateJob{
		JobID:       req.ID,
		At:          time.Now().UTC(),
		MaxAttempts: req.MaxAttempts,
		Request:     fsm.PayloadRef{SHA256: hex.EncodeToString(sum[:]), Size: int64(len(body))},
	}
	_, err = a.node.Propose(cmd, a.timeout)
	switch {
	case err == nil:
		writeJSON(w, http.StatusAccepted, createResponse{ID: req.ID})
	case errors.Is(err, ErrNotLeader):
		a.forward(w, r, body)
	case errors.Is(err, ErrUnavailable):
		writeError(w, http.StatusServiceUnavailable, "sin quórum o sin líder")
	case errors.Is(err, fsm.ErrJobExists):
		writeError(w, http.StatusConflict, "el trabajo ya existe")
	case errors.Is(err, fsm.ErrInvalidCommand):
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

// forward reenvía la petición al líder conocido (D-02). Un solo salto: si ya
// viene reenviada o no hay líder, responde 503.
func (a *API) forward(w http.ResponseWriter, r *http.Request, body []byte) {
	if r.Header.Get(hopHeader) != "" {
		writeError(w, http.StatusServiceUnavailable, "el líder cambió durante el reenvío")
		return
	}
	leader := a.node.LeaderID()
	addr, ok := a.peers[leader]
	if leader == "" || !ok {
		writeError(w, http.StatusServiceUnavailable, "sin líder conocido")
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, "http://"+addr+"/v1/jobs", bytes.NewReader(body))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(hopHeader, string(a.self))
	resp, err := a.client.Do(req)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "el líder no responde")
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func (a *API) getJob(w http.ResponseWriter, r *http.Request) {
	job, ok := a.node.Machine().Get(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, "trabajo no encontrado")
		return
	}
	writeJSON(w, http.StatusOK, job)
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
		Self:   string(a.self),
		Role:   role,
		Leader: string(a.node.LeaderID()),
		Jobs:   a.node.Machine().Len(),
		Digest: hex.EncodeToString(sum[:]),
		Raft:   a.node.Stats(),
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
