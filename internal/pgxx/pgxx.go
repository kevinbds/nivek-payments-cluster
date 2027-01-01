// Package pgxx opens the Postgres pool with tracing and transaction retries.
package pgxx

import (
	"context"
	"errors"
	"net"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/pgxx"

// Open connects to DATABASE_URL and waits for the server. Statements are never
// prepared by name: in the browser every connection shares one Postgres
// session behind a pooler in transaction mode, the same constraint PgBouncer
// imposes. In this mode a []byte goes as bytea, so pass JSON as a string or as
// json.RawMessage.
//
// A pool has 4 connections, or as many as pool_max_conns in the URL says.
func Open(ctx context.Context, service string) (*pgxpool.Pool, error) {
	cfg, err := Config(service)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := platform.WaitFor(ctx, "postgres", refused, func() error { return pool.Ping(ctx) }); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// Config is what Open connects with.
func Config(service string) (*pgxpool.Config, error) {
	url := platform.Env("DATABASE_URL", "postgres://postgres@postgres:5432/postgres?sslmode=disable")
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if !strings.Contains(url, "pool_max_conns") {
		cfg.MaxConns = 4
	}
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	cfg.ConnConfig.DialFunc = func(ctx context.Context, _, addr string) (net.Conn, error) { return platform.DialAddr(ctx, addr) }
	cfg.ConnConfig.LookupFunc = func(_ context.Context, host string) ([]string, error) { return []string{host}, nil }
	cfg.ConnConfig.RuntimeParams["application_name"] = service
	cfg.ConnConfig.Tracer = queryTracer{otel.Tracer(scope)}
	return cfg, nil
}

// refused tells a wrong password, user or database from a server that is
// starting, stopping or out of connections.
func refused(err error) bool {
	pg, ok := errors.AsType[*pgconn.PgError](err)
	return ok && (strings.HasPrefix(pg.Code, "28") || strings.HasPrefix(pg.Code, "3D"))
}

// Ready is the readiness check of a service that cannot work without the
// database. Only the log has the cause: anyone who reaches the port reads the
// answer, and a connection error names the user, the database and its address.
func Ready(pool *pgxpool.Pool) func(context.Context) error {
	var warning platform.Warning
	return func(ctx context.Context) error {
		if err := pool.Ping(ctx); err != nil {
			warning.Say(ctx, "not ready", err)
			return errors.New("the database does not answer")
		}
		return nil
	}
}

// Outcome is an error that undoes a transaction as planned, such as a repeated
// message or a wallet without money. Its span does not count as a failure.
type Outcome string

func (o Outcome) Error() string { return string(o) }

// Fail marks a span with the error that ended it.
func Fail(span trace.Span, err error) {
	if o, ok := errors.AsType[Outcome](err); ok {
		span.SetAttributes(attribute.String("outcome", string(o)))
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

// InTx runs f in a transaction and retries when Postgres asks for it
// (serialization failure or deadlock). f must not have effects outside tx.
//
// The transaction knows the current trace, so the triggers of cdc can store it
// with each change and the trace goes on into the lake.
func InTx(ctx context.Context, pool *pgxpool.Pool, opts pgx.TxOptions, f func(pgx.Tx) error) (err error) {
	if trace.SpanContextFromContext(ctx).IsValid() {
		var span trace.Span
		ctx, span = otel.Tracer(scope).Start(ctx, "transaction")
		defer func() {
			if err != nil {
				Fail(span, err)
			}
			span.End()
		}()
		opts.BeginQuery = begin(ctx, opts)
	}
	for attempt := 1; ; attempt++ {
		err := pgx.BeginTxFunc(ctx, pool, opts, f)
		pg, ok := errors.AsType[*pgconn.PgError](err)
		if err == nil || attempt == 10 || !ok || (pg.Code != "40001" && pg.Code != "40P01") {
			return err
		}
		// Random, or the same transactions meet again.
		wait := min(time.Duration(attempt*attempt)*5*time.Millisecond, 250*time.Millisecond)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait/2 + platform.Jitter(wait)):
		}
	}
}

// begin saves a round trip: it goes with the statement that opens the
// transaction. Nothing in it comes from outside.
func begin(ctx context.Context, opts pgx.TxOptions) string {
	trace := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, trace)
	sql := "begin"
	if opts.BeginQuery != "" {
		sql = opts.BeginQuery
	}
	if opts.IsoLevel != "" {
		sql += " isolation level " + string(opts.IsoLevel)
	}
	if opts.AccessMode != "" {
		sql += " " + string(opts.AccessMode)
	}
	if opts.DeferrableMode != "" {
		sql += " " + string(opts.DeferrableMode)
	}
	return sql + "; set local cluster.traceparent = '" + trace.Get("traceparent") + "'"
}

type queryTracer struct{ trace.Tracer }

var comments = regexp.MustCompile(`(?s)^(\s+|--[^\n]*(\n|$)|/\*.*?\*/)+`)

func (t queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	// Whoever polls has no trace, and one per poll would bury the others.
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}
	name := "postgres query"
	if words := strings.Fields(comments.ReplaceAllString(d.SQL, "")); len(words) > 0 {
		name = "postgres " + strings.ToLower(strings.TrimRight(words[0], ";("))
	}
	ctx, _ = t.Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system.name", "postgresql"), attribute.String("db.query.text", strings.TrimSpace(d.SQL))))
	return context.WithValue(ctx, ownSpan{}, true)
}

type ownSpan struct{}

func (t queryTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if ctx.Value(ownSpan{}) == nil {
		return
	}
	span := trace.SpanFromContext(ctx)
	if d.Err != nil && !errors.Is(d.Err, pgx.ErrNoRows) {
		Fail(span, d.Err)
	}
	if d.CommandTag.Select() {
		span.SetAttributes(attribute.Int64("db.response.returned_rows", d.CommandTag.RowsAffected()))
	}
	span.End()
}
