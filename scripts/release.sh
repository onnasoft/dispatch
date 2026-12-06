#!/usr/bin/env bash
# Construye los paquetes de una versión. No publica nada.
#
#   scripts/release.sh v0.1.0            # genera dist/
#
# Por cada arquitectura (linux/amd64, linux/arm64) crea
#   dist/dispatch-<versión>-linux-<arch>.tar.gz
# con los binarios, install.sh, las unidades de systemd y la documentación. Al final
# escribe dist/SHA256SUMS, que install.sh usa para verificar la descarga.
set -euo pipefail

VERSION="${1:-}"
if [[ ! "$VERSION" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ ]]; then
  echo "uso: $0 vX.Y.Z[-pre]" >&2
  exit 2
fi

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DIST="$ROOT/dist"
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
rm -rf "$DIST"
mkdir -p "$DIST"

LDFLAGS="-s -w -X github.com/onnasoft/dispatch/internal/version.Version=$VERSION"
BINS=(dispatchd dispatchctl dispatch-pki dispatch-keys)

for ARCH in amd64 arm64; do
  NAME="dispatch-$VERSION-linux-$ARCH"
  PKG="$STAGE/$NAME"
  mkdir -p "$PKG/bin" "$PKG/systemd" "$PKG/docs"
  for BIN in "${BINS[@]}"; do
    (cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" \
      go build -trimpath -ldflags "$LDFLAGS" -o "$PKG/bin/$BIN" "./cmd/$BIN")
  done
  cp "$ROOT/scripts/install.sh" "$PKG/"
  cp "$ROOT/deploy/systemd/dispatchd@.service" "$PKG/systemd/"
  cp "$ROOT/README.md" "$ROOT/docs/openapi.yaml" "$PKG/docs/"
  echo "$VERSION" > "$PKG/VERSION"
  tar -C "$STAGE" -czf "$DIST/$NAME.tar.gz" "$NAME"
done

(cd "$DIST" && sha256sum dispatch-*.tar.gz > SHA256SUMS)
echo "paquetes en $DIST:"
cat "$DIST/SHA256SUMS"
