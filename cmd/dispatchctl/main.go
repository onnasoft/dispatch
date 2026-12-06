// dispatchctl opera el cluster desde la línea de comandos con un certificado de cliente
// o de administrador. Sustituye a las llamadas curl de la documentación.
//
// Configuración (flags o variables de entorno):
//
//	-url   DISPATCHCTL_URL    https://host:puerto de cualquier nodo
//	-ca    DISPATCHCTL_CA     ca.pem del cluster
//	-cert  DISPATCHCTL_CERT   certificado de cliente o de administrador
//	-key   DISPATCHCTL_KEY    clave privada de ese certificado
//
// Cliente de la API:
//
//	dispatchctl submit [-idem CLAVE] FICHERO.json|-
//	dispatchctl status [-min-index N] ID
//	dispatchctl result [-o FICHERO] ID
//	dispatchctl cancel ID
//
// Administrador (el certificado debe ser de administrador):
//
//	dispatchctl members
//	dispatchctl add-member -id n4 -address 10.0.0.4:7000
//	dispatchctl remove-member -id n4
//	dispatchctl revoke -serial 490EA06CC1DC638672B33510E423057E
//	dispatchctl revoke -target-cert ./clientes/app-facturas.pem
//
// Los flags van antes de los argumentos posicionales.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/onnasoft/dispatch/internal/pki"
	"github.com/onnasoft/dispatch/internal/version"
)

const (
	indexHeader    = "X-Dispatch-Index"
	minIndexHeader = "X-Dispatch-Min-Index"
	resultStatus   = "X-Result-Status"
)

// conexion agrupa la configuración común y el cliente TLS. url puede listar varios
// nodos separados por comas: si uno responde 409 (no es el líder) o no responde, se
// prueba el siguiente. Así no hace falta conocer la dirección HTTP del líder.
type conexion struct {
	url    string
	urls   []string
	ca     string
	cert   string
	key    string
	client *http.Client
}

func env(name string) string { return os.Getenv(name) }

// comun registra los flags de conexión en un FlagSet.
func comun(fs *flag.FlagSet) *conexion {
	c := &conexion{}
	fs.StringVar(&c.url, "url", env("DISPATCHCTL_URL"), "URL https de un nodo, o varias separadas por comas")
	fs.StringVar(&c.ca, "ca", env("DISPATCHCTL_CA"), "ca.pem del cluster")
	fs.StringVar(&c.cert, "cert", env("DISPATCHCTL_CERT"), "certificado de cliente o de administrador")
	fs.StringVar(&c.key, "key", env("DISPATCHCTL_KEY"), "clave privada del certificado")
	return c
}

// preparar valida la configuración y crea el cliente TLS.
func (c *conexion) preparar() error {
	for nombre, valor := range map[string]string{"-url": c.url, "-ca": c.ca, "-cert": c.cert, "-key": c.key} {
		if valor == "" {
			return fmt.Errorf("falta %s (o su variable de entorno)", nombre)
		}
	}
	for _, u := range strings.Split(c.url, ",") {
		u = strings.TrimSpace(u)
		if !strings.HasPrefix(u, "https://") {
			return fmt.Errorf("-url debe empezar por https://: el cluster solo habla TLS")
		}
		c.urls = append(c.urls, strings.TrimSuffix(u, "/"))
	}
	pool, err := pki.LoadPool(c.ca)
	if err != nil {
		return fmt.Errorf("leer la CA: %w", err)
	}
	cert, err := pki.LoadCert(c.cert, c.key)
	if err != nil {
		return err
	}
	tlsCfg, err := pki.PeerTLS(cert, pool)
	if err != nil {
		return err
	}
	c.client = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}
	return nil
}

// llamar envía una petición probando los nodos en orden. Si uno responde 409 (no es
// el líder) o no responde, se pasa al siguiente. Un código fuera de 2xx se convierte
// en error con el texto que devolvió el servidor.
func (c *conexion) llamar(metodo, ruta string, cuerpo []byte, cabeceras map[string]string) (*http.Response, []byte, error) {
	var ultimo error
	for _, base := range c.urls {
		resp, b, err := c.enviar(base, metodo, ruta, cuerpo, cabeceras)
		if err == nil {
			return resp, b, nil
		}
		ultimo = err
		if resp != nil && resp.StatusCode != http.StatusConflict && resp.StatusCode != http.StatusServiceUnavailable && resp.StatusCode != 0 {
			return resp, b, err // error definitivo: otro nodo daría lo mismo
		}
	}
	return nil, nil, ultimo
}

// enviar hace una sola petición a un nodo.
func (c *conexion) enviar(base, metodo, ruta string, cuerpo []byte, cabeceras map[string]string) (*http.Response, []byte, error) {
	var r io.Reader
	if cuerpo != nil {
		r = bytes.NewReader(cuerpo)
	}
	req, err := http.NewRequest(metodo, base+ruta, r)
	if err != nil {
		return nil, nil, err
	}
	if cuerpo != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range cabeceras {
		req.Header.Set(k, v)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, nil, fmt.Errorf("%s %s: %w", metodo, ruta, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode/100 != 2 {
		return resp, b, fmt.Errorf("%s %s: %s %s", metodo, ruta, resp.Status, strings.TrimSpace(string(b)))
	}
	return resp, b, nil
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "submit":
		err = submit(args)
	case "status":
		err = status(args)
	case "result":
		err = result(args)
	case "cancel":
		err = cancel(args)
	case "members":
		err = members(args)
	case "add-member":
		err = addMember(args)
	case "remove-member":
		err = removeMember(args)
	case "revoke":
		err = revoke(args)
	case "rotate":
		err = rotate(args)
	case "-version", "--version", "version":
		fmt.Println("dispatchctl", version.Version)
		return
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "dispatchctl: comando desconocido %q\n", cmd)
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "dispatchctl:", err)
		os.Exit(1)
	}
}

func submit(args []string) error {
	fs := flag.NewFlagSet("submit", flag.ExitOnError)
	c := comun(fs)
	idem := fs.String("idem", "", "clave de idempotencia (cabecera Idempotency-Key)")
	fs.Parse(args)
	if fs.NArg() != 1 {
		return fmt.Errorf("uso: dispatchctl submit [flags] FICHERO.json|-")
	}
	if err := c.preparar(); err != nil {
		return err
	}
	var cuerpo []byte
	var err error
	if fs.Arg(0) == "-" {
		cuerpo, err = io.ReadAll(os.Stdin)
	} else {
		cuerpo, err = os.ReadFile(fs.Arg(0))
	}
	if err != nil {
		return err
	}
	cab := map[string]string{}
	if *idem != "" {
		cab["Idempotency-Key"] = *idem
	}
	resp, b, err := c.llamar(http.MethodPost, "/api/v1/requests", cuerpo, cab)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(b)))
	if idx := resp.Header.Get(indexHeader); idx != "" {
		fmt.Fprintf(os.Stderr, "índice %s (para leer tras esta escritura: -min-index %s)\n", idx, idx)
	}
	return nil
}

func status(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	c := comun(fs)
	minIdx := fs.String("min-index", "", "índice devuelto por submit: la lectura espera a aplicarlo")
	fs.Parse(args)
	if fs.NArg() != 1 {
		return fmt.Errorf("uso: dispatchctl status [flags] ID")
	}
	if err := c.preparar(); err != nil {
		return err
	}
	cab := map[string]string{}
	if *minIdx != "" {
		cab[minIndexHeader] = *minIdx
	}
	_, b, err := c.llamar(http.MethodGet, "/api/v1/requests/"+fs.Arg(0), nil, cab)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(b)))
	return nil
}

func result(args []string) error {
	fs := flag.NewFlagSet("result", flag.ExitOnError)
	c := comun(fs)
	out := fs.String("o", "", "fichero donde escribir el resultado (por defecto, la salida estándar)")
	fs.Parse(args)
	if fs.NArg() != 1 {
		return fmt.Errorf("uso: dispatchctl result [flags] ID")
	}
	if err := c.preparar(); err != nil {
		return err
	}
	resp, b, err := c.llamar(http.MethodGet, "/api/v1/requests/"+fs.Arg(0)+"/result", nil, nil)
	if err != nil {
		return err
	}
	if *out != "" {
		if err := os.WriteFile(*out, b, 0o600); err != nil {
			return err
		}
	} else {
		os.Stdout.Write(b)
	}
	fmt.Fprintf(os.Stderr, "estado HTTP del destino: %s\n", resp.Header.Get(resultStatus))
	return nil
}

func cancel(args []string) error {
	fs := flag.NewFlagSet("cancel", flag.ExitOnError)
	c := comun(fs)
	fs.Parse(args)
	if fs.NArg() != 1 {
		return fmt.Errorf("uso: dispatchctl cancel [flags] ID")
	}
	if err := c.preparar(); err != nil {
		return err
	}
	_, b, err := c.llamar(http.MethodPost, "/api/v1/requests/"+fs.Arg(0)+"/cancel", []byte("{}"), nil)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(b)))
	return nil
}

func members(args []string) error {
	fs := flag.NewFlagSet("members", flag.ExitOnError)
	c := comun(fs)
	fs.Parse(args)
	if err := c.preparar(); err != nil {
		return err
	}
	_, b, err := c.llamar(http.MethodGet, "/internal/members", nil, nil)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(b)))
	return nil
}

func addMember(args []string) error {
	fs := flag.NewFlagSet("add-member", flag.ExitOnError)
	c := comun(fs)
	id := fs.String("id", "", "ID del nodo (obligatorio)")
	addr := fs.String("address", "", "dirección Raft del nodo, host:puerto (obligatorio)")
	fs.Parse(args)
	if *id == "" || *addr == "" {
		return fmt.Errorf("uso: dispatchctl add-member -id ID -address HOST:PUERTO")
	}
	if err := c.preparar(); err != nil {
		return err
	}
	cuerpo, _ := json.Marshal(map[string]string{"id": *id, "address": *addr})
	_, b, err := c.llamar(http.MethodPost, "/internal/members", cuerpo, nil)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(b)))
	return nil
}

func removeMember(args []string) error {
	fs := flag.NewFlagSet("remove-member", flag.ExitOnError)
	c := comun(fs)
	id := fs.String("id", "", "ID del nodo a retirar (obligatorio)")
	fs.Parse(args)
	if *id == "" {
		return fmt.Errorf("uso: dispatchctl remove-member -id ID")
	}
	if err := c.preparar(); err != nil {
		return err
	}
	_, b, err := c.llamar(http.MethodDelete, "/internal/members/"+*id, nil, nil)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(b)))
	return nil
}

func revoke(args []string) error {
	fs := flag.NewFlagSet("revoke", flag.ExitOnError)
	c := comun(fs)
	serial := fs.String("serial", "", "serial del certificado a revocar (cualquier forma de openssl)")
	certFile := fs.String("target-cert", "", "alternativa: fichero del certificado a revocar")
	fs.Parse(args)
	s := *serial
	if s == "" && *certFile != "" {
		pem, err := os.ReadFile(*certFile)
		if err != nil {
			return err
		}
		leaf, err := pki.ParseCertPEM(pem)
		if err != nil {
			return err
		}
		s = pki.CertSerial(leaf)
	}
	if s == "" {
		return fmt.Errorf("uso: dispatchctl revoke -serial SERIAL | -target-cert FICHERO.pem")
	}
	if err := c.preparar(); err != nil {
		return err
	}
	cuerpo, _ := json.Marshal(map[string]string{"serial": s})
	_, b, err := c.llamar(http.MethodPost, "/internal/certs/revocations", cuerpo, nil)
	if err != nil {
		return err
	}
	fmt.Println(strings.TrimSpace(string(b)))
	return nil
}

// rotate emite un certificado nuevo para el mismo cliente y revoca el anterior, en un
// solo comando. Lee el certificado actual para saber el nombre del cliente y el serial
// a revocar. Orden: emitir y escribir el nuevo; después revocar el viejo. Si la
// revocación falla, el nuevo ya está escrito y el viejo sigue válido: se reintenta
// con `dispatchctl revoke -target-cert`.
//
// Necesita la CA (-ca-dir, con ca.key) y un certificado de administrador (-cert, -key).
func rotate(args []string) error {
	fs := flag.NewFlagSet("rotate", flag.ExitOnError)
	c := comun(fs)
	actual := fs.String("target-cert", "", "certificado de cliente a rotar (obligatorio)")
	caDir := fs.String("ca-dir", "", "directorio de la CA con ca.key (obligatorio)")
	out := fs.String("out", "", "directorio de salida (por defecto, el del certificado actual)")
	fs.Parse(args)
	if *actual == "" || *caDir == "" {
		return fmt.Errorf("uso: dispatchctl rotate -target-cert ACTUAL.pem -ca-dir DIR [-out DIR] -cert ADMIN.pem -key ADMIN.key -url ...")
	}
	pemActual, err := os.ReadFile(*actual)
	if err != nil {
		return err
	}
	viejo, err := pki.ParseCertPEM(pemActual)
	if err != nil {
		return err
	}
	if !pki.IsClient(viejo) {
		return fmt.Errorf("%s no es un certificado de cliente", *actual)
	}
	nombre := viejo.Subject.CommonName
	serialViejo := pki.CertSerial(viejo)

	if err := c.preparar(); err != nil {
		return err
	}
	ca, err := pki.LoadAuthority(*caDir)
	if err != nil {
		return fmt.Errorf("cargar la CA: %w", err)
	}
	keyPEM, csrPEM, err := pki.NewClientRequest(nombre)
	if err != nil {
		return err
	}
	certPEM, err := ca.SignClient(csrPEM)
	if err != nil {
		return err
	}
	dir := *out
	if dir == "" {
		dir = filepath.Dir(*actual)
	}
	sello := time.Now().UTC().Format("20060102T150405Z")
	base := filepath.Join(dir, nombre+"-"+sello)
	if err := os.WriteFile(base+".key", keyPEM, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(base+".pem", certPEM, 0o644); err != nil {
		return err
	}
	fmt.Printf("certificado nuevo: %s.pem (y su clave %s.key)\n", base, base)

	cuerpo, _ := json.Marshal(map[string]string{"serial": serialViejo})
	if _, _, err := c.llamar(http.MethodPost, "/internal/certs/revocations", cuerpo, nil); err != nil {
		return fmt.Errorf("el certificado nuevo está listo, pero no se revocó el anterior (%s): %w. Reintenta con: dispatchctl revoke -target-cert %s", serialViejo, err, *actual)
	}
	fmt.Printf("certificado anterior revocado (serial %s)\n", serialViejo)
	return nil
}

func usage() {
	fmt.Fprintln(os.Stderr, `uso: dispatchctl <comando> [flags] [argumentos]

Cliente de la API (certificado de cliente o de administrador):
  submit [-idem CLAVE] FICHERO.json|-
  status [-min-index N] ID
  result [-o FICHERO] ID
  cancel ID

Administración (certificado de administrador):
  members
  add-member -id ID -address HOST:PUERTO
  remove-member -id ID
  revoke -serial SERIAL | -target-cert FICHERO.pem
  rotate -target-cert ACTUAL.pem -ca-dir DIR [-out DIR]   (emite el nuevo y revoca el anterior)

Conexión: -url, -ca, -cert, -key, o DISPATCHCTL_URL, DISPATCHCTL_CA, DISPATCHCTL_CERT, DISPATCHCTL_KEY.`)
	os.Exit(2)
}
