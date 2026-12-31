// Package api is the payments-api service, the way in for merchants.
//
//	POST /v1/payments                      create, with an Idempotency-Key
//	GET  /v1/payments                      list, newest first, keyset pagination
//	GET  /v1/payments/{id}                 one payment and its history
//	GET  /v1/payments/{id}/proof           posted transfers and entries of one payment
//	POST /v1/payments:import               create from a CSV or JSONL stream
//	GET  /v1/imports/{id}                  progress of an import
//	GET  /v1/imports/{id}/errors           rows that were refused
//	GET  /v1/dead-letters                  messages no consumer could handle
//	POST /v1/dead-letters/{seq}/replay     put one back in its queue
//	GET  /v1/accounts                      ledger balances
//	GET  /v1/invariants                    what must always be true, checked now
//
// Variables: INVARIANTS_INTERVAL (10s, how often they are checked for the
// metrics, 0 to turn off), IMPORT_MAX_PENDING (5000, events waiting in the
// outbox that make an import slow down) and the lab's LAB_DISABLE_IDEMPOTENCY
// and LAB_DISABLE_OUTBOX.
package api

import (
	"context"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments/httpjson"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
)

func init() { service.Register("payments-api", run) }

// Server answers the routes above.
type Server struct {
	pool       *pgxpool.Pool
	box        *outbox.Box
	queue      atomic.Pointer[natsx.Client]
	idempotent bool
	maxPending int64
	patience   time.Duration // of an import, when no event leaves the outbox
	silence    time.Duration // of the client of an import, before it is cut
	lease      time.Duration // of an import, renewed while its request lives
	audit      auditor
}

// New returns a server that keeps its state in pool. It accepts payments
// without a queue; Connect turns on the routes that need one.
func New(pool *pgxpool.Pool) (*Server, error) {
	maxPending, err := platform.EnvInt("IMPORT_MAX_PENDING", 5000, 0, math.MaxInt)
	if err != nil {
		return nil, err
	}
	s := &Server{pool: pool, box: outbox.NewBox(outbox.Payments), maxPending: int64(maxPending), patience: 5 * time.Minute, silence: time.Minute, lease: 30 * time.Second,
		idempotent: !platform.EnvBool("LAB_DISABLE_IDEMPOTENCY")}
	s.audit = auditor{pool: pool, queue: &s.queue, turn: make(chan struct{}, 1)}
	if !s.idempotent {
		slog.Warn("lab: idempotency is off, a repeated request creates another payment")
	}
	return s, nil
}

// Connect gives the server a queue connection.
func (s *Server) Connect(q *natsx.Client) {
	s.queue.Store(q)
	s.box.Connect(q)
}

// Handler routes the requests.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/payments", s.createPayment)
	mux.HandleFunc("GET /v1/payments", s.listPayments)
	mux.HandleFunc("GET /v1/payments/{id}", s.getPayment)
	mux.HandleFunc("GET /v1/payments/{id}/proof", s.paymentProof)
	mux.HandleFunc("POST /v1/payments:import", s.importPayments)
	mux.HandleFunc("GET /v1/imports/{id}", s.getImport)
	mux.HandleFunc("GET /v1/imports/{id}/errors", s.listImportErrors)
	mux.HandleFunc("GET /v1/dead-letters", s.listDeadLetters)
	mux.HandleFunc("POST /v1/dead-letters/{seq}/replay", s.replayDeadLetter)
	mux.HandleFunc("GET /v1/accounts", s.listAccounts)
	mux.HandleFunc("GET /v1/invariants", s.getInvariants)
	return httpjson.Problems(mux)
}

func run(ctx context.Context, _ []string) error {
	interval, err := platform.EnvDuration("INVARIANTS_INTERVAL", 10*time.Second, 0)
	if err != nil {
		return err
	}
	pool, err := pgxx.Open(ctx, "payments-api")
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := migrate.Wait(ctx, pool); err != nil {
		return err
	}
	s, err := New(pool)
	if err != nil {
		return err
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	// The queue may be down for hours: payments are still accepted, because
	// their events wait in the outbox.
	queue := make(chan *natsx.Client, 1)
	go func() {
		defer close(queue)
		var q *natsx.Client
		never := func(error) bool { return false }
		if platform.WaitFor(ctx, "queue", never, func() (err error) { q, err = natsx.Connect(ctx, "payments-api"); return err }) == nil {
			s.Connect(q)
			queue <- q
		}
	}()
	defer func() { // after the last request, which may still use it
		stop()
		if q := <-queue; q != nil {
			q.Close()
		}
	}()
	if interval > 0 {
		wg.Go(func() { s.audit.watch(ctx, interval) })
	}
	slog.Info("payments-api ready")
	return service.ServeHTTP(ctx, platform.PortHTTP, s.Handler(), pgxx.Ready(pool))
}
