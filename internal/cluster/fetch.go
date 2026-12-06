package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"time"

	"github.com/hashicorp/raft"
	"github.com/onnasoft/dispatch/internal/storage"
)

// ErrBlobUnavailable indica que ningún peer tiene el blob pedido.
var ErrBlobUnavailable = errors.New("cluster: blob no disponible en ningún peer")

// maxBlobFetch acota un blob recibido de un peer. Los blobs de petición y de
// resultado ya están acotados al crearse; esto evita que un peer defectuoso
// agote la memoria.
const maxBlobFetch = 64 << 20

// FetchBlob pide un blob a los peers, en orden, hasta que uno lo tenga. Verifica
// el checksum: un peer que devuelve otros bytes se descarta. Se usa cuando el
// nodo no tiene el blob local, por ejemplo tras un cambio de líder.
func FetchBlob(ctx context.Context, client *http.Client, peers map[raft.ServerID]string, self raft.ServerID, sha string) ([]byte, error) {
	if !storage.ValidSHA(sha) {
		return nil, fmt.Errorf("cluster: SHA-256 inválido")
	}
	for id, addr := range peers {
		if id == self {
			continue
		}
		if data, err := fetchFrom(ctx, client, addr, sha); err == nil {
			return data, nil
		}
	}
	return nil, ErrBlobUnavailable
}

func fetchFrom(ctx context.Context, client *http.Client, addr, sha string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+"/internal/blobs/"+sha, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("peer respondió %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBlobFetch+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBlobFetch {
		return nil, errors.New("blob demasiado grande")
	}
	if storage.Sum(data) != sha {
		return nil, errors.New("checksum no coincide")
	}
	return data, nil
}

// ErrKeyUnavailable indica que ningún peer pudo entregar el keyring.
var ErrKeyUnavailable = errors.New("cluster: ningún peer entregó el keyring de cifrado")

// FetchKeyring pide el keyring a los peers, en orden, hasta que uno responda con
// un keyring válido. Es la recuperación de la clave cuando el nodo la ha perdido.
// Sin peers que respondan, devuelve ErrKeyUnavailable: el nodo no arranca sin
// claves.
func FetchKeyring(ctx context.Context, client *http.Client, peers map[raft.ServerID]string, self raft.ServerID) (*storage.Keyring, error) {
	for id, addr := range peers {
		if id == self {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+"/internal/keyring", nil)
		if err != nil {
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		var k storage.Keyring
		err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&k)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK && err == nil {
			return &k, nil
		}
	}
	return nil, ErrKeyUnavailable
}

// RegisterSelf anuncia la dirección HTTP de este nodo al cluster. Prueba las
// semillas en orden hasta que el líder la acepte, y reintenta cada 500 ms hasta que
// ctx termine. Solo acepta el líder: los followers responden 409 y se prueba el
// siguiente.
func RegisterSelf(ctx context.Context, client *http.Client, seeds map[raft.ServerID]string, self raft.ServerID, httpAddr string) error {
	ids := make([]string, 0, len(seeds))
	for id := range seeds {
		ids = append(ids, string(id))
	}
	sort.Strings(ids)
	body, err := json.Marshal(map[string]string{"address": httpAddr})
	if err != nil {
		return err
	}
	for {
		for _, id := range ids {
			addr := seeds[raft.ServerID(id)]
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, "https://"+addr+"/internal/nodes/"+string(self)+"/http", bytes.NewReader(body))
			if err != nil {
				return err
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster: no se registró la dirección de %s: %w", self, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}
