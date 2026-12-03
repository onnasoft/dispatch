package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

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
