package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// testSealer es un cifrador con claves nuevas, para pruebas.
func testSealer(t *testing.T) *Sealer {
	t.Helper()
	s, err := GenerateSealer()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func sealerFrom(t *testing.T, k *Keyring) *Sealer {
	t.Helper()
	s, err := NewSealer(k)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestSealedBlobsRoundTripAndHideContent: el blob se lee igual y el fichero en
// disco no contiene el texto en claro.
func TestSealedBlobsRoundTripAndHideContent(t *testing.T) {
	dir := t.TempDir()
	b, _ := OpenBlobs(dir, testSealer(t))
	secret := []byte("Authorization: Bearer token-muy-secreto")
	sha, err := b.Put(secret)
	if err != nil {
		t.Fatal(err)
	}
	got, err := b.Get(sha)
	if err != nil || !bytes.Equal(got, secret) {
		t.Fatalf("Get = %q, %v", got, err)
	}
	raw, err := os.ReadFile(b.path(sha))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("token-muy-secreto")) || bytes.Contains(raw, []byte("Bearer")) {
		t.Fatal("el fichero en disco contiene el secreto en claro")
	}
}

// TestSealedBlobsSurviveReopenWithSameKeyring: con el mismo keyring, los blobs se
// leen tras reabrir.
func TestSealedBlobsSurviveReopenWithSameKeyring(t *testing.T) {
	dir := t.TempDir()
	k, _ := NewKeyring()
	b, _ := OpenBlobs(dir, sealerFrom(t, k))
	sha, _ := b.Put([]byte("persistente"))

	b2, _ := OpenBlobs(dir, sealerFrom(t, k))
	if got, err := b2.Get(sha); err != nil || string(got) != "persistente" {
		t.Fatalf("tras reabrir: %q, %v", got, err)
	}
}

// TestWrongKeyCannotReadBlobs: un keyring sin la clave del blob no lo abre.
func TestWrongKeyCannotReadBlobs(t *testing.T) {
	dir := t.TempDir()
	b, _ := OpenBlobs(dir, testSealer(t))
	sha, _ := b.Put([]byte("privado"))

	other, _ := OpenBlobs(dir, testSealer(t))
	if _, err := other.Get(sha); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("con otro keyring: %v; se esperaba ErrUnknownKey", err)
	}
}

// TestSameIDDifferentBytesIsDetected: una clave con el mismo ID pero otros bytes
// no abre el blob.
func TestSameIDDifferentBytesIsDetected(t *testing.T) {
	dir := t.TempDir()
	k, _ := NewKeyring()
	b, _ := OpenBlobs(dir, sealerFrom(t, k))
	sha, _ := b.Put([]byte("x"))

	forged := &Keyring{Active: k.Active, Keys: map[uint32][]byte{}}
	for id, key := range k.Keys {
		forged.Keys[id] = append([]byte(nil), key...)
		forged.Keys[id][0] ^= 0xff
	}
	bad, _ := OpenBlobs(dir, sealerFrom(t, forged))
	if _, err := bad.Get(sha); !errors.Is(err, ErrSealed) {
		t.Fatalf("clave alterada con el mismo ID: %v; se esperaba ErrSealed", err)
	}
}

// TestSealedBlobCannotBeRenamed: el SHA es dato asociado. Un blob copiado bajo
// otro nombre no se abre aunque la clave sea la correcta.
func TestSealedBlobCannotBeRenamed(t *testing.T) {
	dir := t.TempDir()
	b, _ := OpenBlobs(dir, testSealer(t))
	shaA, _ := b.Put([]byte("uno"))
	shaB, _ := b.Put([]byte("dos"))

	raw, _ := os.ReadFile(b.path(shaA))
	if err := os.WriteFile(b.path(shaB), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Get(shaB); !errors.Is(err, ErrSealed) {
		t.Fatalf("blob copiado a otro SHA: %v; se esperaba ErrSealed", err)
	}
}

// TestTamperedSealedBlobIsRejected: un byte alterado en disco se detecta.
func TestTamperedSealedBlobIsRejected(t *testing.T) {
	dir := t.TempDir()
	b, _ := OpenBlobs(dir, testSealer(t))
	sha, _ := b.Put([]byte("intacto"))
	raw, _ := os.ReadFile(b.path(sha))
	raw[len(raw)-1] ^= 0x01
	os.WriteFile(b.path(sha), raw, 0o600)
	if _, err := b.Get(sha); !errors.Is(err, ErrSealed) {
		t.Fatalf("blob alterado: %v; se esperaba ErrSealed", err)
	}
}

// TestRotationKeepsOldBlobsReadable: tras rotar, los blobs antiguos siguen
// legibles y los nuevos usan la clave activa nueva.
func TestRotationKeepsOldBlobsReadable(t *testing.T) {
	dir := t.TempDir()
	k, _ := NewKeyring()
	oldActive := k.Active
	s := sealerFrom(t, k)
	b, _ := OpenBlobs(dir, s)
	oldSHA, _ := b.Put([]byte("antiguo"))

	if _, err := k.Rotate(); err != nil {
		t.Fatal(err)
	}
	if k.Active == oldActive {
		t.Fatal("rotar debe cambiar la clave activa")
	}
	s2 := sealerFrom(t, k)
	b2, _ := OpenBlobs(dir, s2)
	if got, err := b2.Get(oldSHA); err != nil || string(got) != "antiguo" {
		t.Fatalf("blob antiguo tras rotar: %q, %v", got, err)
	}
	newSHA, _ := b2.Put([]byte("nuevo"))
	raw, _ := os.ReadFile(b2.path(newSHA))
	if !bytes.HasPrefix(raw, []byte{byte(k.Active >> 24), byte(k.Active >> 16), byte(k.Active >> 8), byte(k.Active)}) {
		t.Fatal("un blob nuevo debe sellarse con la clave activa")
	}
}

// TestMergeAddsUnknownKeysAndRejectsConflicts: merge incorpora claves nuevas y
// rechaza una clave conocida con bytes distintos.
func TestMergeAddsUnknownKeysAndRejectsConflicts(t *testing.T) {
	a, _ := GenerateSealer()
	b, _ := GenerateSealer()
	if err := a.Merge(b.Keyring()); err != nil {
		t.Fatalf("merge de claves nuevas: %v", err)
	}
	if len(a.Keyring().Keys) != 2 {
		t.Fatalf("tras merge hay %d claves; se esperaban 2", len(a.Keyring().Keys))
	}
	forged := b.Keyring()
	for id := range forged.Keys {
		forged.Keys[id][0] ^= 0xff
	}
	if err := a.Merge(forged); err == nil {
		t.Fatal("una clave conocida con bytes distintos debe rechazarse")
	}
}

// TestKeyringFileIsPrivateAndAtomic: el fichero de claves se guarda con 0600, se
// recarga igual y se rechaza si tiene permisos abiertos.
func TestKeyringFileIsPrivateAndAtomic(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.json")
	k, _ := NewKeyring()
	if err := SaveKeyring(path, k); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(path)
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("permisos %v; deben ser 0600", info.Mode().Perm())
	}
	back, err := LoadKeyring(path)
	if err != nil || back.Active != k.Active || !bytes.Equal(back.Keys[k.Active], k.Keys[k.Active]) {
		t.Fatalf("recarga: %v", err)
	}
	os.Chmod(path, 0o644)
	if _, err := LoadKeyring(path); err == nil {
		t.Fatal("un keyring 0644 debe rechazarse")
	}
}

// TestKeyringValidation: clave activa ausente, tamaño incorrecto o vacío se
// rechazan.
func TestKeyringValidation(t *testing.T) {
	k, _ := NewKeyring()
	k.Active = 42
	if err := k.Validate(); err == nil {
		t.Fatal("activa ausente debe rechazarse")
	}
	k2, _ := NewKeyring()
	for id := range k2.Keys {
		k2.Keys[id] = []byte("corta")
	}
	if _, err := NewSealer(k2); err == nil {
		t.Fatal("clave de tamaño incorrecto debe rechazarse")
	}
	if _, err := NewSealer(&Keyring{}); err == nil {
		t.Fatal("keyring vacío debe rechazarse")
	}
	if _, err := OpenBlobs(t.TempDir(), nil); !errors.Is(err, ErrNoSealer) {
		t.Fatalf("sin Sealer: %v", err)
	}
}
