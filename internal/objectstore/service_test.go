//go:build linux

package objectstore

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
)

// One key without the other is a typo. Taking it for the setup without
// credentials would open the store to everybody.
func TestHalfTheCredentials(t *testing.T) {
	const id, secret = "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"
	t.Setenv("OBJECT_STORE_DIR", t.TempDir())
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // a store that starts ends at once
	for set, missing := range map[string]string{id: secret, secret: id} {
		t.Setenv(set, "x")
		t.Setenv(missing, "")
		if err := run(ctx, nil); err == nil || !strings.HasSuffix(err.Error(), missing+" is not") {
			t.Errorf("only %s: %v", set, err)
		}
	}
	for _, half := range []s3.Credentials{{AccessKey: "x"}, {SecretKey: "x"}} {
		r := httptest.NewRequest("PUT", "/lake/k", nil)
		if err := half.Verify(r, time.Now()); !errors.Is(err, s3.ErrSignature) {
			t.Errorf("%+v, not signed: %v", half, err)
		}
		half.Sign(r, s3.UnsignedPayload, time.Now())
		if err := half.Verify(r, time.Now()); !errors.Is(err, s3.ErrSignature) {
			t.Errorf("%+v, signed with it: %v", half, err)
		}
	}
}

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
