# Imagen del nodo Dispatch. Los certificados, la clave del keyring y los datos no van
# en la imagen: se montan en tiempo de ejecución (ver docker-compose.yml).
ARG GO_VERSION=1.27.4
ARG VERSION=dev

FROM golang:${GO_VERSION}-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION
RUN LDFLAGS="-s -w -X github.com/onnasoft/dispatch/internal/version.Version=${VERSION}" \
 && CGO_ENABLED=0 go build -trimpath -ldflags="$LDFLAGS" -o /out/dispatchd ./cmd/dispatchd \
 && CGO_ENABLED=0 go build -trimpath -ldflags="$LDFLAGS" -o /out/dispatchctl ./cmd/dispatchctl

FROM alpine:3.21
# ca-certificates: los trabajos hacen HTTPS hacia destinos externos.
RUN apk add --no-cache ca-certificates \
 && addgroup -S -g 10001 dispatch \
 && adduser -S -D -H -u 10001 -G dispatch dispatch \
 && mkdir -p /var/lib/dispatch \
 && chown dispatch:dispatch /var/lib/dispatch
COPY --from=build /out/dispatchd /out/dispatchctl /usr/local/bin/
USER 10001:10001
VOLUME ["/var/lib/dispatch"]
EXPOSE 7000 8443
ENTRYPOINT ["/usr/local/bin/dispatchd"]
