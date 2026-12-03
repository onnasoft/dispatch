// dispatch-pki genera la CA del cluster y los certificados de cada nodo.
//
//	dispatch-pki ca   -out ./pki
//	dispatch-pki node -ca ./pki -id n1 -ip 10.0.0.1 -out ./pki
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
	os.Exit(2)
}
