package storage

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Errores del cifrado de blobs.
var (
	// ErrSealed indica que un blob cifrado no se puede abrir: contenido alterado o
	// blob copiado bajo otro SHA.
	ErrSealed = errors.New("storage: blob cifrado ilegible (contenido alterado o SHA distinto)")
	// ErrUnknownKey indica que el blob se cifró con una clave que este nodo no tiene.
	ErrUnknownKey = errors.New("storage: blob cifrado con una clave que este nodo no conoce")
	// ErrNoSealer indica que se intentó usar el almacén de blobs sin cifrado.
	ErrNoSealer = errors.New("storage: el almacén de blobs requiere cifrado (no hay Sealer)")
)

// KeySize es el tamaño de cada clave del keyring (AES-256).
const KeySize = 32

// idSize es el prefijo de cada blob con el identificador de su clave.
const idSize = 4

// Keyring es el conjunto de claves de cifrado de un cluster. Una clave está
// activa: con ella se cifran los blobs nuevos. Las demás solo sirven para leer
// blobs antiguos hasta que se reenvuelvan (rotación, decisión D-e).
type Keyring struct {
	Active uint32
	Keys   map[uint32][]byte
}

// NewKeyring crea un keyring con una clave nueva y activa. Es la rotación
// inicial de un cluster vacío.
func NewKeyring() (*Keyring, error) {
	k := &Keyring{Keys: map[uint32][]byte{}}
	if _, err := k.Rotate(); err != nil {
		return nil, err
	}
	return k, nil
}

// Rotate añade una clave nueva, la marca como activa y conserva las anteriores
// para leer blobs antiguos.
func (k *Keyring) Rotate() (uint32, error) {
	if k.Keys == nil {
		k.Keys = map[uint32][]byte{}
	}
	key := make([]byte, KeySize)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return 0, err
	}
	for {
		var b [4]byte
		if _, err := io.ReadFull(rand.Reader, b[:]); err != nil {
			return 0, err
		}
		id := binary.BigEndian.Uint32(b[:])
		if _, taken := k.Keys[id]; id != 0 && !taken {
			k.Keys[id] = key
			k.Active = id
			return id, nil
		}
	}
}

// Validate comprueba que el keyring tiene una clave activa y que todas tienen el
// tamaño correcto.
func (k *Keyring) Validate() error {
	if len(k.Keys) == 0 {
		return errors.New("storage: keyring vacío")
	}
	if _, ok := k.Keys[k.Active]; !ok {
		return errors.New("storage: la clave activa no está en el keyring")
	}
	for id, key := range k.Keys {
		if len(key) != KeySize {
			return fmt.Errorf("storage: la clave %d tiene %d bytes; deben ser %d", id, len(key), KeySize)
		}
	}
	return nil
}

type keyringJSON struct {
	Active uint32     `json:"active"`
	Keys   []keyEntry `json:"keys"`
}

type keyEntry struct {
	ID  uint32 `json:"id"`
	Key []byte `json:"key"`
}

// MarshalJSON serializa el keyring con las claves en base64.
func (k *Keyring) MarshalJSON() ([]byte, error) {
	out := keyringJSON{Active: k.Active}
	for id, key := range k.Keys {
		out.Keys = append(out.Keys, keyEntry{ID: id, Key: key})
	}
	return json.Marshal(out)
}

// UnmarshalJSON lee un keyring y lo valida.
func (k *Keyring) UnmarshalJSON(b []byte) error {
	var in keyringJSON
	if err := json.Unmarshal(b, &in); err != nil {
		return err
	}
	k.Active = in.Active
	k.Keys = map[uint32][]byte{}
	for _, e := range in.Keys {
		if _, dup := k.Keys[e.ID]; dup {
			return fmt.Errorf("storage: clave %d repetida", e.ID)
		}
		k.Keys[e.ID] = e.Key
	}
	return k.Validate()
}

// LoadKeyring lee un keyring de un fichero. Rechaza el fichero si es accesible por
// el grupo o por otros: una clave legible por otros no protege nada.
func LoadKeyring(path string) (*Keyring, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("storage: %s tiene permisos %v; debe ser 0600", path, info.Mode().Perm())
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var k Keyring
	if err := json.Unmarshal(b, &k); err != nil {
		return nil, fmt.Errorf("storage: %s: %w", path, err)
	}
	return &k, nil
}

// SaveKeyring escribe el keyring de forma atómica con permisos 0600.
func SaveKeyring(path string, k *Keyring) error {
	if err := k.Validate(); err != nil {
		return err
	}
	b, err := json.MarshalIndent(k, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".keyring-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// Sealer cifra y descifra blobs con AES-256-GCM (decisión D-e). Cada blob lleva el
// identificador de su clave; el SHA-256 del contenido en claro es el dato asociado,
// así que un blob copiado bajo otro nombre no se abre.
type Sealer struct {
	mu     sync.RWMutex
	active uint32
	keys   map[uint32][]byte
	aeads  map[uint32]cipher.AEAD
}

// NewSealer crea un cifrador con un keyring validado.
func NewSealer(k *Keyring) (*Sealer, error) {
	if err := k.Validate(); err != nil {
		return nil, err
	}
	s := &Sealer{keys: map[uint32][]byte{}, aeads: map[uint32]cipher.AEAD{}}
	for id, key := range k.Keys {
		if err := s.add(id, key); err != nil {
			return nil, err
		}
	}
	s.active = k.Active
	return s, nil
}

// GenerateSealer crea un cifrador con un keyring nuevo: rotación inicial.
func GenerateSealer() (*Sealer, error) {
	k, err := NewKeyring()
	if err != nil {
		return nil, err
	}
	return NewSealer(k)
}

func (s *Sealer) add(id uint32, key []byte) error {
	if len(key) != KeySize {
		return fmt.Errorf("storage: la clave debe tener %d bytes", KeySize)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}
	s.keys[id] = append([]byte(nil), key...)
	s.aeads[id] = aead
	return nil
}

// Keyring devuelve una copia del keyring actual, lista para guardar o servir a un
// peer.
func (s *Sealer) Keyring() *Keyring {
	s.mu.RLock()
	defer s.mu.RUnlock()
	k := &Keyring{Active: s.active, Keys: map[uint32][]byte{}}
	for id, key := range s.keys {
		k.Keys[id] = append([]byte(nil), key...)
	}
	return k
}

// Merge incorpora las claves de otro keyring que este cifrador no tenga. Si un
// identificador existe con bytes distintos, el merge se rechaza: nunca se
// sustituye una clave ya conocida. Si el keyring recibido trae una activa que
// ya conocemos, se adopta como activa.
func (s *Sealer) Merge(k *Keyring) error {
	if err := k.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, key := range k.Keys {
		if have, ok := s.keys[id]; ok {
			if string(have) != string(key) {
				return fmt.Errorf("storage: la clave %d llega con bytes distintos; se rechaza el keyring", id)
			}
			continue
		}
		if err := s.add(id, key); err != nil {
			return err
		}
	}
	if _, ok := s.keys[k.Active]; ok {
		s.active = k.Active
	}
	return nil
}

// Seal cifra plain para el blob sha. Formato: id (4 bytes) || nonce || texto
// cifrado.
func (s *Sealer) Seal(sha string, plain []byte) ([]byte, error) {
	s.mu.RLock()
	id, aead := s.active, s.aeads[s.active]
	s.mu.RUnlock()
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	out := make([]byte, idSize, idSize+len(nonce)+len(plain)+aead.Overhead())
	binary.BigEndian.PutUint32(out, id)
	out = append(out, nonce...)
	return aead.Seal(out, nonce, plain, []byte(sha)), nil
}

// Open descifra un blob sellado para el SHA sha.
func (s *Sealer) Open(sha string, sealed []byte) ([]byte, error) {
	if len(sealed) < idSize {
		return nil, ErrSealed
	}
	id := binary.BigEndian.Uint32(sealed[:idSize])
	s.mu.RLock()
	aead, ok := s.aeads[id]
	s.mu.RUnlock()
	if !ok {
		return nil, ErrUnknownKey
	}
	body := sealed[idSize:]
	n := aead.NonceSize()
	if len(body) < n {
		return nil, ErrSealed
	}
	plain, err := aead.Open(nil, body[:n], body[n:], []byte(sha))
	if err != nil {
		return nil, ErrSealed
	}
	return plain, nil
}
