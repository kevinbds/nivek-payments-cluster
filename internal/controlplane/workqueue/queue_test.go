package workqueue

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func next(t *testing.T, q *Queue) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	key, _ := q.Next(ctx)
	return key
}

func TestKeyIsProcessedOnceAndAgainWhenItChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(time.Second, time.Minute)
		q.Add("a")
		q.Add("a")
		q.Add("b")
		if got := next(t, q); got != "a" {
			t.Fatalf("got %q", got)
		}
		q.Add("a") // changed while a worker has it
		if got := next(t, q); got != "b" {
			t.Fatalf("a is busy, got %q", got)
		}
		if got := next(t, q); got != "" {
			t.Fatalf("got %q before Done", got)
		}
		q.Done("a")
		if got := next(t, q); got != "a" {
			t.Fatalf("the change was missed, got %q", got)
		}
		q.Done("a")
		if got := next(t, q); got != "" {
			t.Fatalf("got %q", got)
		}
	})
}

func TestAddAfterKeepsTheEarliest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(time.Second, time.Minute)
		defer q.Close()
		began := time.Now()
		q.AddAfter("a", 30*time.Second)
		q.AddAfter("a", 10*time.Second)
		q.AddAfter("a", 20*time.Second)
		key, _ := q.Next(t.Context())
		if waited := time.Since(began); key != "a" || waited != 10*time.Second {
			t.Fatalf("got %q after %s", key, waited)
		}
		q.Done("a")
		time.Sleep(time.Minute)
		if got := next(t, q); got != "" {
			t.Errorf("the later times must not add it again, got %q", got)
		}
	})
}

func TestRetryBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := New(time.Second, 5*time.Second)
		defer q.Close()
		for _, want := range []time.Duration{1, 2, 4, 5, 5} {
			began := time.Now()
			q.Retry("a")
			key, _ := q.Next(t.Context())
			q.Done(key)
			if waited := time.Since(began); waited != want*time.Second {
				t.Fatalf("waited %s, want %ds", waited, want)
			}
		}
		q.Forget("a")
		began := time.Now()
		q.Retry("a")
		_, _ = q.Next(t.Context())
		if waited := time.Since(began); waited != time.Second {
			t.Errorf("waited %s after a success", waited)
		}
	})
}

// No key may be with two workers, and no change may be lost.
func TestManyWorkers(t *testing.T) {
	q := New(time.Millisecond, time.Millisecond)
	keys := []string{"a", "b", "c"}
	wanted, seen := map[string]*atomic.Int64{}, map[string]*atomic.Int64{}
	busy := map[string]*atomic.Bool{}
	for _, k := range keys {
		wanted[k], seen[k], busy[k] = new(atomic.Int64), new(atomic.Int64), new(atomic.Bool)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var workers, writers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for {
				k, ok := q.Next(ctx)
				if !ok {
					return
				}
				if !busy[k].CompareAndSwap(false, true) {
					t.Error("two workers have " + k)
				}
				seen[k].Store(wanted[k].Load())
				busy[k].Store(false)
				q.Done(k)
			}
		})
	}
	for _, k := range keys {
		for range 4 {
			writers.Go(func() {
				for range 2000 {
					wanted[k].Add(1)
					q.Add(k)
				}
			})
		}
	}
	writers.Wait()
	deadline := time.Now().Add(10 * time.Second)
	for _, k := range keys {
		for seen[k].Load() != 8000 {
			if time.Now().After(deadline) {
				t.Fatalf("%s: a change was lost, saw %d", k, seen[k].Load())
			}
			time.Sleep(time.Millisecond)
		}
	}
	cancel()
	workers.Wait()
}
