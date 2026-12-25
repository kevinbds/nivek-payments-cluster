package cdc

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

const defaultTables = "payments.payments,payments.transitions,ledger.accounts,ledger.transfers,ledger.entries"

func init() { service.Register("cdc", run) }

func run(ctx context.Context, _ []string) error {
	pool, err := pgxx.Open(ctx, "cdc")
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := migrate.Wait(ctx, pool); err != nil {
		return err
	}
	mq, err := natsx.Connect(ctx, "cdc")
	if err != nil {
		return err
	}
	defer mq.Close()
	var tables []string
	for name := range strings.SplitSeq(platform.Env("CDC_TABLES", defaultTables), ",") {
		tables = append(tables, strings.TrimSpace(name))
	}
	r := newReader(pool, mq, tables)
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	loop := make(chan struct{})
	go func() { defer close(loop); r.run(ctx) }()
	err = service.ServeHTTP(ctx, platform.PortHTTP, r.routes(), nil)
	stop()
	<-loop
	return err
}

// Status of a replica, served at GET /v1/status.
type Status struct {
	Leader    bool   `json:"leader"`
	Position  int64  `json:"position"`
	Published int64  `json:"published"`
	Waiting   bool   `json:"waiting"` // stopped at a hole that a running transaction may fill
	Error     string `json:"error,omitempty"`
}

type reader struct {
	pool   *pgxpool.Pool
	mq     *natsx.Client
	tables []string
	ttl    time.Duration
	idle   time.Duration // between reads that find nothing, five times as long after a while

	status    atomic.Pointer[Status]
	trouble   platform.Warning
	published metric.Int64Counter
	lag       metric.Float64Histogram
}

func newReader(pool *pgxpool.Pool, mq *natsx.Client, tables []string) *reader {
	r := &reader{pool: pool, mq: mq, tables: tables, ttl: 5 * time.Second, idle: 100 * time.Millisecond}
	r.status.Store(&Status{})
	m := otel.Meter(scope)
	r.published, _ = m.Int64Counter("cdc.published.changes", metric.WithDescription("Changes confirmed by the queue"))
	r.lag, _ = m.Float64Histogram("cdc.lag", metric.WithUnit("s"), metric.WithDescription("From the change in the database to the queue"))
	return r
}

func (r *reader) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(r.status.Load())
	})
	return mux
}

// run leads whenever the lease is free, until ctx ends.
func (r *reader) run(ctx context.Context) {
	for ctx.Err() == nil {
		err := r.lead(ctx)
		if err != nil && !errors.Is(err, errLost) && ctx.Err() == nil {
			r.trouble.Say(ctx, "reader stopped, will try again", err)
			r.status.Store(&Status{Error: err.Error()})
		} else {
			r.status.Store(&Status{})
		}
		pause(ctx, r.ttl/5)
	}
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

const batch = 500

// lead reads and publishes while this replica holds the lease.
func (r *reader) lead(ctx context.Context) error {
	l := &lease{pool: r.pool, name: "queue", holder: platform.PodName() + "/" + uuid.NewString()[:8], ttl: r.ttl}
	pos, err := l.acquire(ctx)
	if err != nil {
		return err
	}
	defer func() {
		end, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = l.release(end)
	}()
	slog.InfoContext(ctx, "reading changes", "position", pos, "epoch", l.epoch)

	var src Source = &triggerLog{pool: r.pool, tables: r.tables}
	pub := &publisher{mq: r.mq, tracer: otel.Tracer(scope)}
	st := Status{Leader: true}
	more, resume, dead := true, true, int64(0)
	failures, idle := 0, r.idle
	for saved := time.Now(); ; {
		if more {
			// Rows copied here come out of the same log, in order with the rest.
			if more, err = src.Prepare(ctx); err != nil {
				return err
			}
		}
		if resume {
			last, err := pub.resume(ctx)
			if errors.Is(err, errEmpty) && pos > 0 {
				// The queue lost its volume, and with it changes that are gone
				// from the log. Copying the tables again brings the lake back.
				slog.WarnContext(ctx, "the queue is new, copying the tables again")
				err = src.Restart(ctx)
				more = true
			}
			if err != nil && !errors.Is(err, errEmpty) {
				return err
			}
			pos, resume = max(pos, last.Source.LSN), false
		}
		records, next, waiting, err := src.Read(ctx, pos, batch)
		if err != nil {
			return err
		}
		st.Waiting = waiting
		if len(records) > 0 {
			before := pub.confirmed
			done, err := pub.publish(ctx, records)
			if err != nil {
				// Refused, or the answer was lost. The stream knows how far we got.
				r.trouble.Say(ctx, "publish failed, resuming from the stream", err)
				st.Error = err.Error()
				next = pos
				if done > 0 {
					next = records[done-1].Source.LSN
				}
				resume = true
				failures++
			} else {
				r.lag.Record(ctx, records[0].lag(time.Now()).Seconds())
				st.Error, failures = "", 0
			}
			st.Published = pub.confirmed
			r.published.Add(ctx, pub.confirmed-before)
		}
		pos = next
		st.Position = pos
		copied := st
		r.status.Store(&copied)
		if len(records) > 0 || time.Since(saved) > r.ttl/4 {
			trimmed, err := l.save(ctx, pos)
			if err != nil {
				return err
			}
			saved = time.Now()
			if dead += trimmed; dead > 20*batch {
				// The log is a queue: all of it dies young. PGlite has no
				// autovacuum, and without this the file would only grow.
				long, cancel := context.WithTimeout(ctx, 4*patience)
				_, err := r.pool.Exec(long, "vacuum cdc.change_log")
				cancel()
				if err != nil {
					return err
				}
				dead = 0
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		if len(records) > 0 || waiting {
			idle = r.idle
		}
		switch {
		case failures > 0: // a full stream stays full for a while, but the lease must not run out
			pause(ctx, min(r.idle<<min(failures, 6), r.ttl/2))
		case len(records) < batch && !more:
			pause(ctx, idle)
			idle = min(idle*2, r.idle*5)
		}
	}
}
