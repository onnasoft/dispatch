#!/usr/bin/env bash
# Instala una versión publicada de Dispatch en un equipo Linux con systemd.
#
#   sudo ./install.sh                       # última versión publicada en GitHub
#   sudo ./install.sh --version v0.1.0      # una versión concreta
#   sudo ./install.sh --local ./dist        # desde un directorio de paquetes (sin red)
#
# Hace: verifica el SHA-256 del paquete, instala los binarios, crea el usuario
# "dispatch" y las carpetas, y deja la unidad dispatchd@.service. NO crea certificados
# ni claves: el nodo necesita su certificado, su clave, ca.pem y el keyring, que se
# copian a /etc/dispatch/<nodo>/ (ver el ejemplo en /etc/dispatch/examples/).
#
# Opciones de prueba: --root DIR instala bajo DIR sin tocar el usuario ni systemd.
set -euo pipefail

REPO="${DISPATCH_REPO:-onnasoft/dispatch}"
VERSION=""
LOCAL=""
ROOT=""

usage() {
  sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'
  exit 2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) VERSION="$2"; shift 2 ;;
    --local)   LOCAL="$2"; shift 2 ;;
    --repo)    REPO="$2"; shift 2 ;;
    --root)    ROOT="$2"; shift 2 ;;
    -h|--help) usage ;;
    *) echo "opción desconocida: $1" >&2; usage ;;
  esac
done

die() { echo "install.sh: $*" >&2; exit 1; }

if [[ -z "$ROOT" && "$(id -u)" -ne 0 ]]; then
  die "necesita root (o --root DIR para una instalación de prueba)"
fi

case "$(uname -m)" in
  x86_64|amd64) ARCH=amd64 ;;
  aarch64|arm64) ARCH=arm64 ;;
  *) die "arquitectura no soportada: $(uname -m)" ;;
esac
[[ "$(uname -s)" == Linux ]] || die "solo Linux"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# 1. Obtener el paquete y SHA256SUMS.
if [[ -n "$LOCAL" ]]; then
  SRC="$LOCAL"
  [[ -n "$VERSION" ]] || VERSION="$(ls "$SRC"/dispatch-v*-linux-"$ARCH".tar.gz 2>/dev/null | sed -E 's/.*dispatch-(v[^/]*)-linux-.*/\1/' | sort -V | tail -1)"
  [[ -n "$VERSION" ]] || die "no hay paquetes para $ARCH en $LOCAL"
else
  if [[ -z "$VERSION" ]]; then
    VERSION="$(curl -fsSL "https://api.github.com/repos/$REPO/releases/latest" | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p')"
    [[ -n "$VERSION" ]] || die "no se pudo saber la última versión de $REPO"
  fi
  SRC="$TMP/descarga"
  mkdir -p "$SRC"
  BASE="https://github.com/$REPO/releases/download/$VERSION"
  curl -fsSL -o "$SRC/SHA256SUMS" "$BASE/SHA256SUMS"
  curl -fsSL -o "$SRC/dispatch-$VERSION-linux-$ARCH.tar.gz" "$BASE/dispatch-$VERSION-linux-$ARCH.tar.gz"
fi

PAQUETE="dispatch-$VERSION-linux-$ARCH.tar.gz"
[[ -f "$SRC/$PAQUETE" ]] || die "falta $PAQUETE en $SRC"
[[ -f "$SRC/SHA256SUMS" ]] || die "falta SHA256SUMS en $SRC"

# 2. Verificar antes de desempaquetar. Si el checksum no coincide, no se instala nada.
(cd "$SRC" && grep " $PAQUETE\$" SHA256SUMS | sha256sum -c --status) \
  || die "el SHA-256 de $PAQUETE no coincide con SHA256SUMS; no se instala"
echo "paquete $PAQUETE verificado"

tar -xzf "$SRC/$PAQUETE" -C "$TMP"
PKG="$TMP/dispatch-$VERSION-linux-$ARCH"
[[ "$(cat "$PKG/VERSION")" == "$VERSION" ]] || die "el paquete no es de la versión $VERSION"

# 3. Binarios: se copian con nombre temporal y se renombran, así un fallo a medias no
#    deja un binario roto.
BIN="$ROOT/usr/local/bin"
mkdir -p "$BIN"
for B in dispatchd dispatchctl dispatch-pki dispatch-keys; do
  install -m 0755 "$PKG/bin/$B" "$BIN/.$B.new"
  mv -f "$BIN/.$B.new" "$BIN/$B"
done

# 4. Usuario y carpetas. Certificados y configuración: solo lectura para el servicio.
if [[ -z "$ROOT" ]]; then
  getent group dispatch >/dev/null || groupadd --system dispatch
  id -u dispatch >/dev/null 2>&1 || useradd --system --gid dispatch --no-create-home \
    --home-dir /var/lib/dispatch --shell /usr/sbin/nologin dispatch
fi
if [[ -z "$ROOT" ]]; then
  install -d -m 0750 -o root -g dispatch /etc/dispatch /etc/dispatch/examples
  install -d -m 0750 -o dispatch -g dispatch /var/lib/dispatch
else
  install -d -m 0750 "$ROOT/etc/dispatch" "$ROOT/etc/dispatch/examples" "$ROOT/var/lib/dispatch"
fi
install -d -m 0755 "$ROOT/usr/local/share/dispatch"

# 5. Unidad de systemd y ejemplo de configuración de nodo.
install -d -m 0755 "$ROOT/etc/systemd/system"
install -m 0644 "$PKG/systemd/dispatchd@.service" "$ROOT/etc/systemd/system/dispatchd@.service"
cat > "$ROOT/etc/dispatch/examples/nodo.env.example" <<'EJ'
# Copiar a /etc/dispatch/<nodo>.env (por ejemplo n1.env). Una sola línea.
# Ajustar nodo, direcciones y peers. Solo el primer nodo lleva -bootstrap, y solo una vez.
DISPATCHD_ARGS=-id n1 -data /var/lib/dispatch/n1 -raft 0.0.0.0:7000 -http 0.0.0.0:8443 -advertise n1.internal:8443 -peers n1=n1.internal:7000@n1.internal:8443,n2=n2.internal:7000@n2.internal:8443,n3=n3.internal:7000@n3.internal:8443 -bootstrap -key-file /etc/dispatch/n1/keyring.json -cert /etc/dispatch/n1/cert.pem -cert-key /etc/dispatch/n1/cert.key -ca /etc/dispatch/n1/ca.pem
EJ
chmod 0644 "$ROOT/etc/dispatch/examples/nodo.env.example"

# 6. Registro de la versión instalada.
echo "$VERSION" > "$ROOT/usr/local/share/dispatch/VERSION"

if [[ -z "$ROOT" ]] && command -v systemctl >/dev/null 2>&1; then
  systemctl daemon-reload
fi

echo "Dispatch $VERSION instalado en $BIN."
cat <<MSG

Siguientes pasos (una vez por nodo):
  1. Crear /etc/dispatch/<nodo>/ (root:dispatch, 0750) y copiar ahí:
       cert.pem, ca.pem            root:dispatch, 0640
       cert.key, keyring.json      dispatch:dispatch, 0600  (dispatchd rechaza el keyring si no es 0600)
  2. Crear /etc/dispatch/<nodo>.env a partir de /etc/dispatch/examples/nodo.env.example.
  3. systemctl enable --now dispatchd@<nodo>

Actualizar: volver a ejecutar install.sh con la nueva --version y reiniciar los nodos
uno a uno, esperando a que vuelvan a responder antes de seguir.
MSG
