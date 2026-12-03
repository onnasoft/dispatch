// dispatchd es un miembro del cluster de Atlas Dispatch: un proceso con su
// propio directorio de datos, transporte raft y API HTTP.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/cluster"
	"github.com/onnasoft/dispatch/internal/execution"
)

func main() {
	var (
		id        = flag.String("id", "", "id de este nodo (obligatorio)")
		dataDir   = flag.String("data", "", "directorio de datos (obligatorio)")
		raftAddr  = flag.String("raft", "", "dirección del transporte raft de este nodo (obligatoria)")
		httpAddr  = flag.String("http", "", "dirección HTTP de este nodo (obligatoria)")
		peersArg  = flag.String("peers", "", "miembros: id=raft@http separados por comas, incluido este nodo")
		bootstrap = flag.Bool("bootstrap", false, "forma el cluster con los miembros de -peers; ignorado si ya existe estado")
		heartbeat = flag.Duration("heartbeat", time.Second, "intervalo de heartbeat de raft")
		timeout   = flag.Duration("timeout", 5*time.Second, "tiempo máximo para confirmar una escritura")
		slots     = flag.Int("slots", 4, "ejecuciones simultáneas por nodo (D-09)")
		hostSlots = flag.Int("host-slots", 2, "ejecuciones simultáneas por host de destino")
		attempt   = flag.Duration("attempt-timeout", 30*time.Second, "tiempo máximo por intento HTTP")
		maxResp   = flag.Int64("max-response", 1<<20, "tamaño máximo de la respuesta HTTP en bytes")
		maxPend   = flag.Int("max-pending", 10000, "trabajos pendientes máximos del cluster; al llegar, POST responde 503")
		drain     = flag.Duration("drain", 10*time.Second, "tiempo que el apagado espera a los trabajos en curso")
	)
	flag.Parse()
	if *id == "" || *dataDir == "" || *raftAddr == "" || *httpAddr == "" || *peersArg == "" {
		flag.Usage()
		os.Exit(2)
	}

	httpPeers, servers, err := parsePeers(*peersArg)
	if err != nil {
		log.Fatalf("dispatchd: -peers: %v", err)
	}

	trans, err := raft.NewTCPTransport(*raftAddr, nil, 3, 2*time.Second, os.Stderr)
	if err != nil {
		log.Fatalf("dispatchd: transporte raft: %v", err)
	}
	node, err := cluster.Open(cluster.Options{
		ID:        raft.ServerID(*id),
		DataDir:   *dataDir,
		Transport: trans,
		Timing:    cluster.Timing{Drain: *drain},
		Tune: func(cfg *raft.Config) {
			cfg.HeartbeatTimeout = *heartbeat
			cfg.ElectionTimeout = *heartbeat
			cfg.LeaderLeaseTimeout = *heartbeat / 2
		},
	})
	if err != nil {
		log.Fatalf("dispatchd: abrir nodo: %v", err)
	}

	if *bootstrap {
		err := node.Bootstrap(servers)
		if err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			log.Fatalf("dispatchd: bootstrap: %v", err)
		}
	}

	fetchClient := &http.Client{Timeout: *timeout}
	exec := execution.NewExecutor(node.Blobs(), execution.ExecutorOptions{
		AttemptTimeout: *attempt,
		MaxResponse:    *maxResp,
		Fetch: func(ctx context.Context, sha string) ([]byte, error) {
			return cluster.FetchBlob(ctx, fetchClient, httpPeers, raft.ServerID(*id), sha)
		},
	})
	node.StartWorker(exec, cluster.WorkerOptions{
		Slots:   *slots,
		Timeout: *timeout,
		Admit:   execution.NewHostGate(node.Blobs(), *hostSlots),
	})

	api := cluster.NewAPI(node, cluster.APIOptions{Self: raft.ServerID(*id), Peers: httpPeers, Timeout: *timeout, MaxPending: *maxPend})
	srv := &http.Server{Addr: *httpAddr, Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		log.Printf("dispatchd %s: raft %s, http %s", *id, *raftAddr, *httpAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("dispatchd: http: %v", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(shutdown)
	if err := node.Close(); err != nil {
		log.Printf("dispatchd: cerrar nodo: %v", err)
	}
	trans.Close()
}

// parsePeers lee "id=raft@http,id=raft@http" y devuelve las direcciones HTTP y
// los servidores de raft para el bootstrap.
func parsePeers(s string) (map[raft.ServerID]string, []raft.Server, error) {
	httpPeers := map[raft.ServerID]string{}
	var servers []raft.Server
	for _, item := range strings.Split(s, ",") {
		id, rest, ok := strings.Cut(strings.TrimSpace(item), "=")
		if !ok {
			return nil, nil, fmt.Errorf("entrada %q: se espera id=raft@http", item)
		}
		raftA, httpA, ok := strings.Cut(rest, "@")
		if !ok {
			return nil, nil, fmt.Errorf("entrada %q: se espera id=raft@http", item)
		}
		sid := raft.ServerID(id)
		if _, dup := httpPeers[sid]; dup {
			return nil, nil, fmt.Errorf("miembro %q repetido", id)
		}
		httpPeers[sid] = httpA
		servers = append(servers, raft.Server{ID: sid, Address: raft.ServerAddress(raftA), Suffrage: raft.Voter})
	}
	return httpPeers, servers, nil
}
