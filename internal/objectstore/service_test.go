//go:build linux

package objectstore

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"syscall"
	"testing"
	"time"
)

// A store that cannot write any more looks healthy to the probes, so the
// process has to end for somebody to start it again.
func TestEndsWhenTheJournalFails(t *testing.T) {
	// An address of its own, since every service uses port 8080.
	t.Setenv("LISTEN_HOST", fmt.Sprintf("127.%d.%d.1", 1+rand.IntN(250), rand.IntN(250)))
	s := open(t, t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ended := make(chan error, 1)
	go func() { ended <- serveUntilBroken(ctx, Handler{Store: s}) }()
	breakJournal(s)
	if err := s.CreateBucket("more"); !errors.Is(err, syscall.EIO) {
		t.Fatal(err)
	}
	if err := <-ended; !errors.Is(err, syscall.EIO) || ctx.Err() != nil {
		t.Fatalf("it ended with %v", err)
	}
}
