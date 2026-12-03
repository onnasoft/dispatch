package execution

import (
	"testing"

	"github.com/onnasoft/dispatch/internal/storage"
)

// testSealer devuelve un cifrador con claves nuevas, para los nodos de prueba.
func testSealer(t *testing.T) *storage.Sealer {
	t.Helper()
	s, err := storage.GenerateSealer()
	if err != nil {
		t.Fatal(err)
	}
	return s
}
