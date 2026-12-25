// Command lake-writer moves changes into the lake and builds silver and gold.
// It is an image of its own because the table format adds code that no other
// pod needs.
package main

import (
	"os"

	_ "github.com/kevinbds/nivek-payments-cluster/internal/lake/writer"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
)

func main() { service.Main("lake-writer", os.Args[1:]) }
