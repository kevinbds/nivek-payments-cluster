//go:build !js

package natsx_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
)

func connect(t *testing.T) (context.Context, *natsx.Client) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	c, err := natsx.Connect(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.NC.Close)
	return ctx, c
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timeout: " + what)
		}
	}
}

func TestPublishTwiceDeliversOnce(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	for range 2 {
		if err := c.Publish(ctx, "payments.requested", "same-id", []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	info, err := c.JS.Stream(ctx, "PAYMENTS")
	if err != nil {
		t.Fatal(err)
	}
	if n := info.CachedInfo().State.Msgs; n != 1 {
		t.Fatalf("stream holds %d messages, want 1", n)
	}
}

func TestRetryThenDeadLetter(t *testing.T) {
	testkit.NATS(t)
	ctx, c := connect(t)
	var flaky, poison, broken atomic.Int32
	go func() {
		_ = c.Consume(ctx, natsx.Consumer{Stream: "PAYMENTS", Name: "t", Subjects: []string{"payments.requested"}, MaxDeliver: 3}, func(_ context.Context, m natsx.Message) error {
			switch string(m.Data) {
			case "flaky":
				if flaky.Add(1) < 2 {
					return errors.New("try again")
				}
			case "poison":
				poison.Add(1)
				return errors.New("always fails")
			case "broken":
				broken.Add(1)
				return natsx.Permanent(errors.New("bad payload"))
			}
			return nil
		})
	}()
	for _, id := range []string{"flaky", "poison", "broken"} {
		if err := c.Publish(ctx, "payments.requested", id, []byte(id)); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	dead := map[string]int{}
	go func() {
		_ = c.Consume(ctx, natsx.Consumer{Stream: "DLQ", Name: "morgue", Subjects: []string{"dlq.t.>"}}, func(_ context.Context, m natsx.Message) error {
			mu.Lock()
			dead[string(m.Data)]++
			mu.Unlock()
			return nil
		})
	}()
	eventually(t, "two dead letters", func() bool { mu.Lock(); defer mu.Unlock(); return len(dead) == 2 })
	if flaky.Load() != 2 || poison.Load() != 3 || broken.Load() != 1 {
		t.Fatalf("attempts: flaky=%d poison=%d broken=%d", flaky.Load(), poison.Load(), broken.Load())
	}
}

func TestPostgresKit(t *testing.T) {
	testkit.Postgres(t)
	p, err := pgxx.Open(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var n int
	if err := p.QueryRow(t.Context(), "select $1::int", 7).Scan(&n); err != nil || n != 7 {
		t.Fatal(n, err)
	}
}
