// Package version guarda la versión del binario. La fija el build con -ldflags
// "-X github.com/onnasoft/dispatch/internal/version.Version=vX.Y.Z".
package version

// Version es la versión del release. "dev" en un build sin fijar.
var Version = "dev"
