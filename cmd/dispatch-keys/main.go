// dispatch-keys gestiona el keyring de cifrado de blobs de un nodo.
//
//	dispatch-keys init   -file keyring.json   crea un keyring nuevo (falla si ya existe)
//	dispatch-keys rotate -file keyring.json   añade una clave nueva y la marca como activa
//
// Rotar no re-cifra los blobs existentes: las claves antiguas siguen sirviendo para
// leerlos. Tras rotar, copia el fichero a los demás nodos o reinícialos: cada nodo
// incorpora al arrancar las claves nuevas de sus peers (ver README, sección 11).
package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/onnasoft/dispatch/internal/storage"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	path := fs.String("file", "", "fichero del keyring (obligatorio)")
	fs.Parse(os.Args[2:])
	if *path == "" {
		usage()
	}
	switch cmd {
	case "init":
		if _, err := os.Stat(*path); err == nil {
			log.Fatalf("dispatch-keys: %s ya existe; no se sobrescribe", *path)
		}
		k, err := storage.NewKeyring()
		if err != nil {
			log.Fatal(err)
		}
		if err := storage.SaveKeyring(*path, k); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("keyring nuevo en %s (clave activa %d)\n", *path, k.Active)
	case "rotate":
		k, err := storage.LoadKeyring(*path)
		if err != nil {
			log.Fatalf("dispatch-keys: %v", err)
		}
		previous := k.Active
		id, err := k.Rotate()
		if err != nil {
			log.Fatal(err)
		}
		if err := storage.SaveKeyring(*path, k); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("clave activa %d (antes %d); las claves anteriores siguen legibles\n", id, previous)
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "uso: dispatch-keys init|rotate -file FICHERO")
	os.Exit(2)
}
