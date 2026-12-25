package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
)

// Stats is what happened since the load last changed.
type Stats struct {
	Sent     int64 `json:"sent"`     // payments, not counting repeated requests
	Accepted int64 `json:"accepted"` // payments created
	Replayed int64 `json:"replayed"` // repeated requests that got the first answer
	Refused  int64 `json:"refused"`  // 4xx
	Failed   int64 `json:"failed"`   // no answer or 5xx, after retrying
	Shed     int64 `json:"shed"`     // not sent, because too many requests were waiting
	// CreatedTwice counts repeated requests that made another payment. It
	// stays at zero while the API protects idempotency.
	CreatedTwice int64   `json:"created_twice"`
	Rate         float64 `json:"rate"` // payments accepted per second, average
	P50          float64 `json:"p50_ms"`
	P95          float64 `json:"p95_ms"`
	P99          float64 `json:"p99_ms"`
}

// sender sends one load until it is stopped.
//
// Arrivals follow a clock (a Poisson process) and do not wait for answers,
// as real customers do. A generator that waits slows down together with the
// system and hides the problem it should show. What it cannot send because
// Concurrency requests are open is counted as shed.
type sender struct {
	load   Load
	url    string
	client *http.Client
	slots  chan struct{}

	mu        sync.Mutex
	stats     Stats
	started   time.Time
	latencies []float64 // the last ones, in milliseconds
	at        int
}

func newSender(load Load, url string, client *http.Client) *sender {
	return &sender{load: load, url: url, client: client, slots: make(chan struct{}, load.Concurrency), started: time.Now()}
}

func (s *sender) run(ctx context.Context, seed uint64) {
	if s.load.Rate == 0 {
		return
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	source := newTraffic(seed, s.load)
	timing := rand.New(rand.NewPCG(seed, 2))
	next := time.Now()
	for {
		if behind := time.Since(next); behind > time.Second {
			next = time.Now() // the machine or the tab slept: do not send it all at once
		} else if behind < 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(-behind):
			}
		} else if ctx.Err() != nil {
			return
		}
		next = next.Add(time.Duration(timing.ExpFloat64() / s.load.Rate * float64(time.Second)))
		p := source.next()
		repeat := timing.Float64() < s.load.Duplicates
		select {
		case s.slots <- struct{}{}:
			wg.Go(func() {
				defer func() { <-s.slots }()
				s.pay(ctx, p, repeat)
			})
		default:
			s.count(func(st *Stats) { st.Shed++ })
		}
	}
}

// pay sends one payment. A repeated one goes out twice at the same time with
// the same key, like a customer who presses the button twice.
func (s *sender) pay(ctx context.Context, p payments.Request, repeat bool) {
	key := uuid.New().String()
	s.count(func(st *Stats) { st.Sent++ })
	var again sync.WaitGroup
	var second reply
	if repeat {
		again.Go(func() { second = s.post(ctx, key, p) })
	}
	first := s.post(ctx, key, p)
	again.Wait()
	s.count(func(st *Stats) {
		for _, r := range []reply{first, second} {
			switch {
			case r.status == 0 && r.err == nil: // not repeated
			case r.err != nil || r.status >= 500:
				if ctx.Err() == nil {
					st.Failed++
				}
			case r.status >= 400:
				st.Refused++
			case r.replayed:
				st.Replayed++
			default:
				st.Accepted++
			}
		}
		if first.id != "" && second.id != "" && first.id != second.id {
			st.CreatedTwice++
		}
	})
}

type reply struct {
	status   int
	id       string
	replayed bool
	err      error
}

// post retries when there is no answer. The key makes that safe.
func (s *sender) post(ctx context.Context, key string, p payments.Request) (r reply) {
	body, err := json.Marshal(p)
	if err != nil {
		return reply{err: err}
	}
	for attempt := range 3 {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return r
			case <-time.After(rand.N(200 * time.Millisecond << attempt)):
			}
		}
		start := time.Now()
		r = s.once(ctx, key, body)
		if r.err == nil {
			s.observe(time.Since(start))
		}
		if r.err == nil && r.status < 500 {
			return r
		}
	}
	return r
}

func (s *sender) once(ctx context.Context, key string, body []byte) reply {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url+"/v1/payments", bytes.NewReader(body))
	if err != nil {
		return reply{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	res, err := s.client.Do(req)
	if err != nil {
		return reply{err: err}
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	if err != nil {
		return reply{err: err}
	}
	r := reply{status: res.StatusCode, replayed: res.Header.Get("Idempotent-Replayed") == "true"}
	if r.status < 300 {
		var made struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(b, &made); err != nil || made.ID == "" {
			return reply{err: fmt.Errorf("answer without an id: %w", err)}
		}
		r.id = made.ID
	}
	return r
}

func (s *sender) count(f func(*Stats)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(&s.stats)
}

func (s *sender) observe(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	const keep = 2000
	ms := float64(d.Microseconds()) / 1000
	if len(s.latencies) < keep {
		s.latencies = append(s.latencies, ms)
		return
	}
	s.latencies[s.at] = ms
	s.at = (s.at + 1) % keep
}

func (s *sender) snapshot() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	if secs := time.Since(s.started).Seconds(); secs > 0 {
		st.Rate = math.Round(float64(st.Accepted)/secs*10) / 10
	}
	if n := len(s.latencies); n > 0 {
		sorted := slices.Sorted(slices.Values(s.latencies))
		st.P50, st.P95, st.P99 = sorted[n*50/100], sorted[n*95/100], sorted[n*99/100]
	}
	return st
}
