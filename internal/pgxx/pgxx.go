// Package pgxx opens the Postgres pool with tracing and transaction retries.
package pgxx

import (
	"context"
	"errors"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/pgxx"

// Open connects to DATABASE_URL. Statements are never prepared by name: in the
// browser every connection shares one Postgres session behind a pooler in
// transaction mode, the same constraint PgBouncer imposes.
func Open(ctx context.Context, service string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(platform.Env("DATABASE_URL", "postgres://postgres@postgres:5432/postgres?sslmode=disable"))
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 4
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	cfg.ConnConfig.DialFunc = func(ctx context.Context, _, addr string) (net.Conn, error) { return platform.DialAddr(ctx, addr) }
	cfg.ConnConfig.LookupFunc = func(_ context.Context, host string) ([]string, error) { return []string{host}, nil }
	cfg.ConnConfig.RuntimeParams["application_name"] = service
	cfg.ConnConfig.Tracer = queryTracer{otel.Tracer(scope)}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	for wait := 50 * time.Millisecond; ; wait = min(wait*2, 2*time.Second) {
		if err = pool.Ping(ctx); err == nil {
			return pool, nil
		}
		select {
		case <-ctx.Done():
			pool.Close()
			return nil, errors.Join(ctx.Err(), err)
		case <-time.After(wait):
		}
	}
}

// InTx runs f in a transaction and retries when Postgres asks for it
// (serialization failure or deadlock). f must not have effects outside tx.
func InTx(ctx context.Context, pool *pgxpool.Pool, opts pgx.TxOptions, f func(pgx.Tx) error) error {
	for attempt := 1; ; attempt++ {
		err := pgx.BeginTxFunc(ctx, pool, opts, f)
		var pg *pgconn.PgError
		if err == nil || attempt == 5 || !errors.As(err, &pg) || (pg.Code != "40001" && pg.Code != "40P01") {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt*attempt) * 5 * time.Millisecond):
		}
	}
}

type queryTracer struct{ trace.Tracer }

func (t queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	sql := strings.TrimSpace(d.SQL)
	op, _, _ := strings.Cut(sql, " ")
	ctx, _ = t.Start(ctx, "postgres "+strings.ToLower(strings.TrimRight(op, ";")), trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system.name", "postgresql"), attribute.String("db.query.text", sql)))
	return ctx
}

func (t queryTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	span := trace.SpanFromContext(ctx)
	if d.Err != nil && !errors.Is(d.Err, pgx.ErrNoRows) {
		span.RecordError(d.Err)
		span.SetStatus(codes.Error, d.Err.Error())
	}
	span.SetAttributes(attribute.Int64("db.response.returned_rows", d.CommandTag.RowsAffected()))
	span.End()
}
