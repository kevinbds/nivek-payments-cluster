// Command payments-cluster is every Go service in one binary, chosen by the
// first argument. The browser downloads and compiles it once for all pods.
package main

import (
	"fmt"
	"os"

	"github.com/kevinbds/nivek-payments-cluster/internal/service"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	if _, ok := service.Lookup(os.Args[1]); !ok {
		usage()
	}
	service.Main(os.Args[1], os.Args[2:])
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: payments-cluster <service>\n\nservices:")
	for _, n := range service.Names() {
		fmt.Fprintln(os.Stderr, "  "+n)
	}
	os.Exit(2)
}
