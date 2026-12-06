// dispatch-pki genera la CA del cluster y los certificados de cada nodo.
//
//	dispatch-pki ca   -out ./pki
//	dispatch-pki node -ca ./pki -id n1 -ip 10.0.0.1 -out ./pki
//
// Administrador. La clave se genera en el equipo del administrador y solo viaja la
// petición (CSR) a quien opera la CA:
//
//	dispatch-pki admin-req  -id ana -out ./admin      # en el equipo del administrador
//	dispatch-pki admin-sign -ca ./pki -csr ./admin/ana.csr -out ./admin/ana.pem
//
// Cliente de la API. Mismo flujo: la clave se queda en el equipo del cliente.
//
//	dispatch-pki client-req  -id app-facturas -out ./clientes
//	dispatch-pki client-sign -ca ./pki -csr ./clientes/app-facturas.csr -out ./clientes/app-facturas.pem
//
// El certificado de administrador no sirve como certificado de nodo, y los nodos
// no lo necesitan: solo necesitan ca.pem.
//
// La clave privada de la CA (ca.key) debe guardarse fuera de los nodos. Cada nodo
// solo necesita su certificado, su clave y ca.pem.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/onnasoft/dispatch/internal/pki"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "ca":
		fs := flag.NewFlagSet("ca", flag.ExitOnError)
		out := fs.String("out", "", "directorio de salida (obligatorio)")
		name := fs.String("name", "atlas-dispatch", "nombre común de la CA")
		fs.Parse(os.Args[2:])
		if *out == "" {
			usage()
		}
		if _, err := os.Stat(filepath.Join(*out, "ca.key")); err == nil {
			log.Fatalf("dispatch-pki: %s ya contiene una CA; no se sobrescribe", *out)
		}
		ca, err := pki.NewAuthority(*name)
		if err != nil {
			log.Fatal(err)
		}
		if err := ca.WriteCA(*out); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("CA escrita en %s (ca.key es secreta)\n", *out)
	case "node":
		fs := flag.NewFlagSet("node", flag.ExitOnError)
		caDir := fs.String("ca", "", "directorio de la CA (obligatorio)")
		id := fs.String("id", "", "identificador del nodo (obligatorio)")
		ips := fs.String("ip", "", "IP o IPs separadas por comas que usará el nodo")
		dns := fs.String("dns", "", "nombres DNS separados por comas")
		out := fs.String("out", "", "directorio de salida (obligatorio)")
		fs.Parse(os.Args[2:])
		if *caDir == "" || *id == "" || *out == "" {
			usage()
		}
		ca, err := pki.LoadAuthority(*caDir)
		if err != nil {
			log.Fatalf("dispatch-pki: cargar la CA: %v", err)
		}
		var addrs []net.IP
		for _, s := range split(*ips) {
			ip := net.ParseIP(s)
			if ip == nil {
				log.Fatalf("dispatch-pki: IP inválida %q", s)
			}
			addrs = append(addrs, ip)
		}
		cert, err := ca.Issue(*id, addrs, split(*dns))
		if err != nil {
			log.Fatal(err)
		}
		if err := os.MkdirAll(*out, 0o700); err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(*out, *id+".pem"), cert.CertPEM, 0o644); err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(*out, *id+".key"), cert.KeyPEM, 0o600); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("certificado de %s escrito en %s\n", *id, *out)
	case "admin-req":
		fs := flag.NewFlagSet("admin-req", flag.ExitOnError)
		id := fs.String("id", "", "nombre del administrador (obligatorio)")
		out := fs.String("out", "", "directorio de salida (obligatorio)")
		fs.Parse(os.Args[2:])
		if *id == "" || *out == "" {
			usage()
		}
		keyPEM, csrPEM, err := pki.NewAdminRequest(*id)
		if err != nil {
			log.Fatal(err)
		}
		if err := os.MkdirAll(*out, 0o700); err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(*out, *id+".key"), keyPEM, 0o600); err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(*out, *id+".csr"), csrPEM, 0o644); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("petición de %s en %s (la clave .key no sale de este equipo)\n", *id, *out)
	case "admin-sign":
		fs := flag.NewFlagSet("admin-sign", flag.ExitOnError)
		caDir := fs.String("ca", "", "directorio de la CA (obligatorio)")
		csrFile := fs.String("csr", "", "petición de certificado (obligatorio)")
		out := fs.String("out", "", "fichero del certificado de administrador (obligatorio)")
		fs.Parse(os.Args[2:])
		if *caDir == "" || *csrFile == "" || *out == "" {
			usage()
		}
		ca, err := pki.LoadAuthority(*caDir)
		if err != nil {
			log.Fatalf("dispatch-pki: cargar la CA: %v", err)
		}
		csrPEM, err := os.ReadFile(*csrFile)
		if err != nil {
			log.Fatal(err)
		}
		certPEM, err := ca.SignAdmin(csrPEM)
		if err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(*out, certPEM, 0o644); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("certificado de administrador escrito en %s (validez %s)\n", *out, pki.AdminValidity)
	case "client-req":
		fs := flag.NewFlagSet("client-req", flag.ExitOnError)
		id := fs.String("id", "", "nombre del cliente (obligatorio)")
		out := fs.String("out", "", "directorio de salida (obligatorio)")
		fs.Parse(os.Args[2:])
		if *id == "" || *out == "" {
			usage()
		}
		keyPEM, csrPEM, err := pki.NewClientRequest(*id)
		if err != nil {
			log.Fatal(err)
		}
		if err := os.MkdirAll(*out, 0o700); err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(*out, *id+".key"), keyPEM, 0o600); err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(*out, *id+".csr"), csrPEM, 0o644); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("petición de cliente %s en %s (la clave .key no sale de este equipo)\n", *id, *out)
	case "client-sign":
		fs := flag.NewFlagSet("client-sign", flag.ExitOnError)
		caDir := fs.String("ca", "", "directorio de la CA (obligatorio)")
		csrFile := fs.String("csr", "", "petición de certificado (obligatorio)")
		out := fs.String("out", "", "fichero del certificado de cliente (obligatorio)")
		fs.Parse(os.Args[2:])
		if *caDir == "" || *csrFile == "" || *out == "" {
			usage()
		}
		ca, err := pki.LoadAuthority(*caDir)
		if err != nil {
			log.Fatalf("dispatch-pki: cargar la CA: %v", err)
		}
		csrPEM, err := os.ReadFile(*csrFile)
		if err != nil {
			log.Fatal(err)
		}
		certPEM, err := ca.SignClient(csrPEM)
		if err != nil {
			log.Fatal(err)
		}
		if err := os.WriteFile(*out, certPEM, 0o644); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("certificado de cliente escrito en %s (validez %s)\n", *out, pki.ClientValidity)
	default:
		usage()
	}
}

func split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func usage() {
	fmt.Fprintln(os.Stderr, "uso: dispatch-pki ca -out DIR [-name N]")
	fmt.Fprintln(os.Stderr, "     dispatch-pki node -ca DIR -id ID -ip IP[,IP] [-dns N[,N]] -out DIR")
	fmt.Fprintln(os.Stderr, "     dispatch-pki admin-req -id NOMBRE -out DIR")
	fmt.Fprintln(os.Stderr, "     dispatch-pki admin-sign -ca DIR -csr FICHERO -out FICHERO")
	fmt.Fprintln(os.Stderr, "     dispatch-pki client-req -id NOMBRE -out DIR")
	fmt.Fprintln(os.Stderr, "     dispatch-pki client-sign -ca DIR -csr FICHERO -out FICHERO")
	os.Exit(2)
}
