//go:build !js

package pgxx_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func open(t *testing.T) (*pgxpool.Pool, *tracetest.SpanRecorder) {
	testkit.Postgres(t)
	spans := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	pool, err := pgxx.Open(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool, spans
}

func TestTransactionKnowsItsTrace(t *testing.T) {
	pool, _ := open(t)
	ctx, span := otel.Tracer("test").Start(t.Context(), "request")
	defer span.End()
	var parent, level string
	err := pgxx.InTx(ctx, pool, pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, "select current_setting('cluster.traceparent'), current_setting('transaction_isolation')").Scan(&parent, &level)
	})
	if err != nil || len(parent) != 55 || parent[3:35] != span.SpanContext().TraceID().String() || level != "serializable" {
		t.Fatal(parent, level, err)
	}
	// It must not leak into the next transaction of the same session.
	for range 8 {
		if err := pool.QueryRow(t.Context(), "select coalesce(current_setting('cluster.traceparent', true), '')").Scan(&parent); err != nil || parent != "" {
			t.Fatal(parent, err)
		}
	}
}

func TestSpans(t *testing.T) {
	pool, spans := open(t)
	if _, err := pool.Exec(t.Context(), "select 1"); err != nil {
		t.Fatal(err)
	}
	if n := len(spans.Started()); n != 0 {
		t.Fatalf("%d spans without a parent", n)
	}
	ctx, span := otel.Tracer("test").Start(t.Context(), "request")
	if _, err := pool.Exec(ctx, "-- name: secret\n/* more */ select\n1"); err != nil {
		t.Fatal(err)
	}
	span.End()
	var names []string
	for _, s := range spans.Ended() {
		names = append(names, s.Name())
	}
	if len(names) != 2 || names[0] != "postgres select" {
		t.Fatalf("%q", names)
	}
}

// A transaction that ends as planned must not look like a failure in the graph
// of services. One that the database refused must.
func TestOutcomeIsNoFailure(t *testing.T) {
	pool, spans := open(t)
	ctx, request := otel.Tracer("test").Start(t.Context(), "request")
	defer request.End()
	const repeated = pgxx.Outcome("already done")
	if err := pgxx.InTx(ctx, pool, pgx.TxOptions{}, func(pgx.Tx) error { return fmt.Errorf("later: %w", repeated) }); !errors.Is(err, repeated) {
		t.Fatal(err)
	}
	if err := pgxx.InTx(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error { _, err := tx.Exec(ctx, "select 1/0"); return err }); err == nil {
		t.Fatal("no error")
	}
	var got []string
	for _, s := range spans.Ended() {
		if s.Name() == "transaction" {
			got = append(got, s.Status().Code.String())
		}
	}
	if !slices.Equal(got, []string{"Unset", "Error"}) {
		t.Fatal(got)
	}
}

func TestReady(t *testing.T) {
	testkit.Postgres(t)
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	proxy := testkit.NewProxy(t, fmt.Sprintf("127.0.0.1:%d", cfg.ConnConfig.Port))
	t.Setenv("DATABASE_URL", "postgres://postgres@"+proxy.Addr+"/postgres?sslmode=disable&pool_max_conns=7")
	pool, err := pgxx.Open(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if n := pool.Config().MaxConns; n != 7 {
		t.Errorf("%d connections, the URL says 7", n)
	}
	ready := pgxx.Ready(pool)
	if err := ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	var lines bytes.Buffer
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&lines, nil)))
	defer slog.SetDefault(before)
	proxy.Cut()
	for range 3 {
		if err := ready(t.Context()); err == nil || err.Error() != "the database does not answer" {
			t.Fatal(err)
		}
	}
	if log := lines.String(); strings.Count(log, "\n") != 1 || !strings.Contains(log, "err=") {
		t.Fatalf("want one line with the cause: %q", log)
	}
}

func TestHotRow(t *testing.T) {
	pool, _ := open(t)
	if _, err := pool.Exec(t.Context(), "create table hot (n int); insert into hot values (0)"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 50 {
				err := pgxx.InTx(t.Context(), pool, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
					var n int
					if err := tx.QueryRow(context.Background(), "select n from hot").Scan(&n); err != nil {
						return err
					}
					_, err := tx.Exec(context.Background(), "update hot set n = $1", n+1)
					return err
				})
				if err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	var n int
	if err := pool.QueryRow(t.Context(), "select n from hot").Scan(&n); err != nil || n != 200 {
		t.Fatal(n, err)
	}
}

func TestWrongPasswordFailsAtOnce(t *testing.T) {
	url := testkit.Postgres(t)
	t.Setenv("DATABASE_URL", url+"&dbname=missing")
	if _, err := pgxx.Open(t.Context(), "test"); err == nil {
		t.Fatal("it connected")
	}
}
