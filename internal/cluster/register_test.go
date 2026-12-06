package cluster

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/storage"
)

// TestNodesRegisterTheirHTTPAddress: cada nodo anuncia su dirección HTTP y todos
// los nodos la ven desde el log. Un nodo no puede registrar la dirección de otro.
func TestNodesRegisterTheirHTTPAddress(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	ac.leader()

	for _, id := range ac.ids {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := RegisterSelf(ctx, ac.clients[id], ac.peers, id, ac.peers[id])
		cancel()
		if err != nil {
			t.Fatalf("registro de %s: %v", id, err)
		}
	}

	// Todos los nodos aplican el registro: la dirección de cada uno aparece en el
	// estado de los tres.
	deadline := time.Now().Add(10 * time.Second)
	for _, id := range ac.ids {
		for {
			got := ac.nodes[id].Machine().HTTPAddrs()
			ok := len(got) == len(ac.ids)
			for _, other := range ac.ids {
				if got[string(other)] != ac.peers[other] {
					ok = false
				}
			}
			if ok {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s no aplicó todas las direcciones: %v", id, got)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// Un nodo no puede registrar la dirección de otro: 403, aunque tenga certificado
	// de la CA.
	var other raft.ServerID
	for _, id := range ac.ids {
		if id != ac.ids[0] {
			other = id
			break
		}
	}
	code, _, _ := doAs(t, ac.clients[ac.ids[0]], ac.peers[ac.ids[0]], http.MethodPut,
		fmt.Sprintf("/internal/nodes/%s/http", other), `{"address":"127.0.0.1:1"}`)
	if code != http.StatusForbidden {
		t.Fatalf("registrar la dirección de otro nodo: %d; se esperaba 403", code)
	}

	// Con las direcciones del log, la replicación y las escrituras siguen funcionando.
	if code, _ := ac.create(ac.ids[0], validBody("tras-registro"), nil); code != http.StatusAccepted {
		t.Fatalf("POST tras el registro: %d; se esperaba 202", code)
	}
}

// TestAddressesComeFromTheLogWithoutSeeds: una vez registradas, las direcciones de
// los votantes salen del log. Una API sin semilla -peers las resuelve igual.
func TestAddressesComeFromTheLogWithoutSeeds(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	ac.leader()
	for _, id := range ac.ids {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := RegisterSelf(ctx, ac.clients[id], ac.peers, id, ac.peers[id]); err != nil {
			cancel()
			t.Fatal(err)
		}
		cancel()
	}
	id := ac.ids[0]
	deadline := time.Now().Add(10 * time.Second)
	for len(ac.nodes[id].Machine().HTTPAddrs()) != len(ac.ids) {
		if time.Now().After(deadline) {
			t.Fatal("el registro no llegó al log")
		}
		time.Sleep(10 * time.Millisecond)
	}
	api := NewAPI(ac.nodes[id], APIOptions{Self: id, Timeout: time.Second})
	addrs, total := api.voters()
	if total != len(ac.ids) || len(addrs) != len(ac.ids) {
		t.Fatalf("votantes: %d con dirección de %d; se esperaban %d", len(addrs), total, len(ac.ids))
	}
	for _, other := range ac.ids {
		if addrs[other] != ac.peers[other] {
			t.Fatalf("%s: %q; se esperaba %q", other, addrs[other], ac.peers[other])
		}
	}
}

// TestReplicationReachesVoterFoundOnlyInTheLog: con tres votantes el quórum de
// réplica es uno. El nodo "dead" se registra en un puerto cerrado, así que el blob
// solo puede confirmarse en "live". Esa dirección sale únicamente del log, porque la
// API del líder no tiene semillas: la prueba es determinista.
func TestReplicationReachesVoterFoundOnlyInTheLog(t *testing.T) {
	ac := newAPICluster(t, Timing{})
	lid, leader := ac.leader()
	var dead, live raft.ServerID
	for _, id := range ac.ids {
		if id == lid {
			continue
		}
		if dead == "" {
			dead = id
		} else {
			live = id
		}
	}
	for _, id := range ac.ids {
		addr := ac.peers[id]
		if id == dead {
			addr = "127.0.0.1:1"
		}
		if err := leader.RegisterMember(string(id), addr, 5*time.Second); err != nil {
			t.Fatalf("registro de %s: %v", id, err)
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(leader.Machine().HTTPAddrs()) != len(ac.ids) {
		if time.Now().After(deadline) {
			t.Fatal("el registro no llegó al líder")
		}
		time.Sleep(10 * time.Millisecond)
	}

	api := NewAPI(leader, APIOptions{Self: lid, Timeout: 3 * time.Second, Client: ac.clients[lid]})
	blob := []byte("replica-solo-en-el-log")
	sha := storage.Sum(blob)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := api.replicate(ctx, sha, blob); err != nil {
		t.Fatalf("replicate: %v", err)
	}
	if !ac.nodes[live].Blobs().Has(sha) {
		t.Fatal("el único peer alcanzable no tiene el blob: la dirección del log no se usó")
	}
}
