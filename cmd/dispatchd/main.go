// dispatchd es un miembro del cluster de Atlas Dispatch: un proceso con su
// propio directorio de datos, transporte raft y API HTTP.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/onnasoft/dispatch/internal/version"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/cluster"
	"github.com/onnasoft/dispatch/internal/execution"
	"github.com/onnasoft/dispatch/internal/pki"
	"github.com/onnasoft/dispatch/internal/storage"
)

func main() {
	var (
		id        = flag.String("id", "", "id de este nodo (obligatorio)")
		dataDir   = flag.String("data", "", "directorio de datos (obligatorio)")
		raftAddr  = flag.String("raft", "", "dirección de escucha del transporte raft (obligatoria)")
		httpAddr  = flag.String("http", "", "dirección de escucha HTTPS de este nodo (obligatoria)")
		advertise = flag.String("advertise", "", "dirección HTTPS que los demás usan para llegar a este nodo (host:puerto). Por defecto, -http")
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
		keyFile   = flag.String("key-file", "", "keyring de cifrado de blobs (obligatorio; permisos 0600). Si falta, se pide a los peers")
		certFile  = flag.String("cert", "", "certificado del nodo emitido por la CA del cluster (obligatorio)")
		certKey   = flag.String("cert-key", "", "clave privada del certificado del nodo (obligatoria, permisos 0600)")
		caFile    = flag.String("ca", "", "certificado de la CA del cluster (obligatorio)")
	)
	showVersion := flag.Bool("version", false, "muestra la versión y termina")
	flag.Parse()
	if *showVersion {
		fmt.Println("dispatchd", version.Version)
		return
	}
	if *id == "" || *dataDir == "" || *raftAddr == "" || *httpAddr == "" || *peersArg == "" ||
		*keyFile == "" || *certFile == "" || *certKey == "" || *caFile == "" {
		flag.Usage()
		os.Exit(2)
	}

	// Sin TLS no hay arranque: la CA y el certificado del nodo son obligatorios.
	pool, err := pki.LoadPool(*caFile)
	if err != nil {
		log.Fatalf("dispatchd: CA: %v", err)
	}
	nodeCert, err := pki.ReadNodeCert(*certFile, *certKey)
	if err != nil {
		log.Fatalf("dispatchd: certificado: %v", err)
	}
	peerTLS, err := pki.PeerTLS(nodeCert, pool)
	if err != nil {
		log.Fatalf("dispatchd: TLS de peers: %v", err)
	}
	serverTLS, err := pki.ServerTLS(nodeCert, pool)
	if err != nil {
		log.Fatalf("dispatchd: TLS del servidor: %v", err)
	}
	peerClient := &http.Client{Timeout: *timeout, Transport: &http.Transport{TLSClientConfig: peerTLS}}

	httpPeers, servers, err := parsePeers(*peersArg)
	if err != nil {
		log.Fatalf("dispatchd: -peers: %v", err)
	}

	sealer, err := loadSealer(*keyFile, *dataDir, *bootstrap, httpPeers, raft.ServerID(*id), peerClient)
	if err != nil {
		log.Fatalf("dispatchd: claves: %v", err)
	}

	trans, err := cluster.NewTLSTransport(*raftAddr, nodeCert, pool)
	if err != nil {
		log.Fatalf("dispatchd: transporte raft: %v", err)
	}
	node, err := cluster.Open(cluster.Options{
		ID:        raft.ServerID(*id),
		DataDir:   *dataDir,
		Transport: trans,
		Timing:    cluster.Timing{Drain: *drain},
		Sealer:    sealer,
		Logger:    slog.New(slog.NewJSONHandler(os.Stderr, nil)),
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

	exec := execution.NewExecutor(node.Blobs(), execution.ExecutorOptions{
		AttemptTimeout: *attempt,
		MaxResponse:    *maxResp,
		Fetch: func(ctx context.Context, sha string) ([]byte, error) {
			return cluster.FetchBlob(ctx, peerClient, httpPeers, raft.ServerID(*id), sha)
		},
	})
	node.StartWorker(exec, cluster.WorkerOptions{
		Slots:   *slots,
		Timeout: *timeout,
		Admit:   execution.NewHostGate(node.Blobs(), *hostSlots),
	})

	api := cluster.NewAPI(node, cluster.APIOptions{
		Self: raft.ServerID(*id), Peers: httpPeers, Timeout: *timeout, MaxPending: *maxPend, Client: peerClient,
	})
	srv := &http.Server{
		Addr:              *httpAddr,
		Handler:           api.Handler(),
		TLSConfig:         serverTLS,
		ReadHeaderTimeout: 5 * time.Second,
		ConnState: func(_ net.Conn, st http.ConnState) {
			switch st {
			case http.StateNew:
				node.Metrics().ActiveConns.Inc()
			case http.StateClosed, http.StateHijacked:
				node.Metrics().ActiveConns.Dec()
			}
		},
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// La dirección anunciada es la que los demás usan. Sin host (":8443") no sirve.
	adv := *advertise
	if adv == "" {
		adv = *httpAddr
	}
	if host, _, err := net.SplitHostPort(adv); err != nil || host == "" {
		log.Fatalf("dispatchd: la dirección anunciada %q necesita host:puerto; usa -advertise", adv)
	}
	// El nodo se da a conocer al cluster sin que nadie edite -peers en los demás.
	// Reintenta hasta conseguirlo o hasta el apagado.
	go func() {
		if err := cluster.RegisterSelf(ctx, peerClient, httpPeers, raft.ServerID(*id), adv); err != nil {
			if ctx.Err() == nil {
				log.Printf("dispatchd: %v", err)
			}
			return
		}
		log.Printf("dispatchd %s: dirección %s registrada en el cluster", *id, adv)
	}()
	go func() {
		log.Printf("dispatchd %s: raft %s, https %s", *id, *raftAddr, *httpAddr)
		if err := srv.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("dispatchd: https: %v", err)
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

// loadSealer obtiene el keyring de cifrado de este nodo:
//   - si el fichero existe, lo usa, e incorpora las claves nuevas de un peer
//     (propagación de la rotación);
//   - si falta, lo pide a los peers por mTLS. Un cluster vacío que arranca con
//     -bootstrap genera la clave inicial si ningún peer responde (rotación
//     inicial, sin datos que reenvolver);
//   - si no consigue ninguna clave, falla: sin clave no hay blobs legibles.
func loadSealer(path, dataDir string, bootstrap bool, peers map[raft.ServerID]string, self raft.ServerID, client *http.Client) (*storage.Sealer, error) {
	if _, err := os.Stat(path); err == nil {
		kr, err := storage.LoadKeyring(path)
		if err != nil {
			return nil, err
		}
		s, err := storage.NewSealer(kr)
		if err != nil {
			return nil, err
		}
		syncKeys(s, path, peers, self, client)
		return s, nil
	}

	kr, err := fetchKeyring(peers, self, client, 15*time.Second)
	if err != nil {
		if !bootstrap || hasState(dataDir) {
			return nil, fmt.Errorf("no hay keyring local y ningún peer lo entregó (%v)", err)
		}
		log.Printf("dispatchd: cluster nuevo: generando la clave inicial")
		if kr, err = storage.NewKeyring(); err != nil {
			return nil, err
		}
	}
	if err := storage.SaveKeyring(path, kr); err != nil {
		return nil, err
	}
	return storage.NewSealer(kr)
}

// syncKeys pide el keyring a un peer y añade las claves que no conocemos.
// Es best effort: sin peers, el nodo sigue con sus claves locales.
func syncKeys(s *storage.Sealer, path string, peers map[raft.ServerID]string, self raft.ServerID, client *http.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	remote, err := cluster.FetchKeyring(ctx, client, peers, self)
	if err != nil {
		return
	}
	before := len(s.Keyring().Keys)
	if err := s.Merge(remote); err != nil {
		log.Printf("dispatchd: keyring de un peer rechazado: %v", err)
		return
	}
	if after := s.Keyring(); len(after.Keys) != before {
		if err := storage.SaveKeyring(path, after); err != nil {
			log.Printf("dispatchd: guardar keyring: %v", err)
		}
	}
}

// fetchKeyring reintenta pedir el keyring a los peers hasta que uno responda o
// venza el plazo.
func fetchKeyring(peers map[raft.ServerID]string, self raft.ServerID, client *http.Client, wait time.Duration) (*storage.Keyring, error) {
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	for {
		kr, err := cluster.FetchKeyring(ctx, client, peers, self)
		if err == nil {
			return kr, nil
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// hasState indica si el directorio de datos ya tiene estado de raft.
func hasState(dataDir string) bool {
	_, err := os.Stat(filepath.Join(dataDir, "raft.db"))
	return err == nil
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
