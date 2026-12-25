// Command hog ends in the way its argument says.
package main

import (
	"fmt"
	"os"
	"strconv"
)

var kept [][]byte

func main() {
	switch os.Args[1] {
	case "parked": // Like a server, where the reason of a crash is far from the end of what it prints.
		for range 50 {
			go func() { select {} }()
		}
		fallthrough
	case "memory":
		for {
			b := make([]byte, 1<<20)
			for i := range b {
				b[i] = 1
			}
			kept = append(kept, b)
		}
	case "garbage": // Allocates much more than the limit, but keeps nothing.
		for i := range 2000 {
			b := make([]byte, 1<<20)
			b[i] = 1
			kept = [][]byte{b}
		}
	case "panic":
		// The text alone must not look like the real thing.
		fmt.Fprintln(os.Stderr, "fatal error: out of memory")
		panic("on purpose")
	case "exit":
		code, _ := strconv.Atoi(os.Args[2])
		fmt.Print("last words without a newline")
		os.Exit(code)
	}
}
