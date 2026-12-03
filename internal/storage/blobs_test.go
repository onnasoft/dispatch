package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBlobPutGetRoundTrip(t *testing.T) {
	b, err := OpenBlobs(t.TempDir(), testSealer(t))
	if err != nil {
		t.Fatal(err)
	}
	sha, err := b.Put([]byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := b.Get(sha)
	if err != nil || !bytes.Equal(got, []byte("payload")) {
		t.Fatalf("Get = %q, %v", got, err)
	}
	if !b.Has(sha) {
		t.Fatal("Has = false tras Put")
	}
}

func TestPutVerifiedRejectsWrongChecksum(t *testing.T) {
	b, _ := OpenBlobs(t.TempDir(), testSealer(t))
	err := b.PutVerified(Sum([]byte("otro")), []byte("payload"))
	if !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("PutVerified = %v; se esperaba ErrChecksumMismatch", err)
	}
	if b.Has(Sum([]byte("payload"))) {
		t.Fatal("un blob con checksum incorrecto quedó guardado")
	}
}

func TestGetDetectsCorruptedBlob(t *testing.T) {
	dir := t.TempDir()
	b, _ := OpenBlobs(dir, testSealer(t))
	sha, _ := b.Put([]byte("sano"))
	if err := os.WriteFile(filepath.Join(dir, sha[:2], sha), []byte("dañado"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Un fichero que no es un blob sellado se rechaza: por clave desconocida si sus
	// primeros bytes no son un ID conocido, o por autenticación si lo son.
	if _, err := b.Get(sha); !errors.Is(err, ErrSealed) && !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("Get de blob dañado = %v; se esperaba rechazo", err)
	}
}

func TestInvalidSHAIsRejected(t *testing.T) {
	b, _ := OpenBlobs(t.TempDir(), testSealer(t))
	for _, bad := range []string{"", "../../etc/passwd", "ABCDEF", "zz"} {
		if _, err := b.Get(bad); err == nil {
			t.Fatalf("Get(%q) aceptó un SHA inválido", bad)
		}
		if b.Has(bad) {
			t.Fatalf("Has(%q) = true", bad)
		}
	}
}

func TestGCRemovesOnlyOldUnreferencedBlobs(t *testing.T) {
	dir := t.TempDir()
	b, _ := OpenBlobs(dir, testSealer(t))
	oldOrphan, _ := b.Put([]byte("huérfano-viejo"))
	oldRef, _ := b.Put([]byte("referenciado-viejo"))
	newOrphan, _ := b.Put([]byte("huérfano-nuevo"))

	past := time.Now().Add(-2 * time.Hour)
	for _, sha := range []string{oldOrphan, oldRef} {
		if err := os.Chtimes(filepath.Join(dir, sha[:2], sha), past, past); err != nil {
			t.Fatal(err)
		}
	}

	grace := time.Now().Add(-time.Hour) // periodo de gracia de 1 h
	removed, err := b.GC(func(sha string) bool { return sha == oldRef }, grace)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("GC eliminó %d blobs; se esperaba 1", removed)
	}
	if b.Has(oldOrphan) {
		t.Fatal("el huérfano viejo sobrevivió al GC")
	}
	if !b.Has(oldRef) {
		t.Fatal("el blob referenciado se eliminó")
	}
	if !b.Has(newOrphan) {
		t.Fatal("un huérfano dentro del periodo de gracia se eliminó")
	}
}

func TestDirOpensBlobsStore(t *testing.T) {
	d, err := Open(t.TempDir(), testSealer(t))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	sha, err := d.Blobs.Put([]byte("x"))
	if err != nil || !d.Blobs.Has(sha) {
		t.Fatalf("blobs no operativos: %v", err)
	}
}
