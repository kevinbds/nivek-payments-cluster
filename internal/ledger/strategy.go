package ledger

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// strategy posts one transfer: it records it with l.write and updates the
// balance of each account. Strategies differ only in how they make sure that
// nobody else changes a balance between the moment it is read and the moment
// it is written.
type strategy func(ctx context.Context, l *Ledger, t transfer) error

var strategies = map[string]strategy{
	"naive":        naive,
	"atomic":       atomic,
	"optimistic":   optimistic,
	"pessimistic":  pessimistic,
	"serializable": serializable,
}

// write is what every strategy has in common: one transaction with the
// transfer, the balances (move), the entries and the event. A transfer that
// is already there undoes everything, which is the deduplication.
func (l *Ledger) write(ctx context.Context, t transfer, opts pgx.TxOptions, move func(*outbox.Tx) error) error {
	return l.box.Once(ctx, l.pool, opts, func(tx *outbox.Tx) error {
		tx.Later(`insert into ledger.transfers (id, dedup_key, payment_id, kind, status, currency)
			values ($1, $2, $3, 'payment', 'posted', $4) on conflict (dedup_key) do nothing`, t.id, t.key, t.paymentID, t.currency).Exec(orElse(errRepeated))
		if err := move(tx); err != nil {
			return err
		}
		enter(tx, t)
		return tx.Emit(ctx, outbox.Event{Aggregate: t.paymentID, Subject: payments.SubjectLedgerPosted,
			Body: payments.LedgerEvent{PaymentID: t.paymentID, TransferID: t.id, Status: "posted"}})
	})
}

// orElse checks that a statement changed a row, and fails with err if not.
func orElse(err error) func(pgconn.CommandTag) error {
	return func(tag pgconn.CommandTag) error {
		if tag.RowsAffected() == 0 {
			return err
		}
		return nil
	}
}

// enter writes the entries of a transfer.
func enter(tx *outbox.Tx, t transfer) {
	accounts, amounts := make([]string, len(t.legs)), make([]int64, len(t.legs))
	for i, leg := range t.legs {
		accounts[i], amounts[i] = leg.account, leg.amount
	}
	tx.Later("insert into ledger.entries (transfer_id, account_id, amount) select $1, * from unnest($2::text[], $3::bigint[])", t.id, accounts, amounts)
}

// account is a row that a strategy read into memory.
type account struct {
	id, kind string
	balance  int64
	version  int64
}

// add returns the account after a leg, or errFunds.
func (a account) add(amount int64) (account, error) {
	a.balance += amount
	a.version++
	if a.kind == "customer" && a.balance < 0 {
		return a, errFunds
	}
	return a, nil
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func read(ctx context.Context, q querier, sql, id string) (a account, err error) {
	err = q.QueryRow(ctx, sql, id).Scan(&a.id, &a.kind, &a.balance, &a.version)
	return a, err
}

const maxAttempts = 50

// post runs the strategy, and again when it lost a race. The random pause
// keeps the losers from meeting again at the same instant.
func (l *Ledger) post(ctx context.Context, t transfer) error {
	for attempt := 1; ; attempt++ {
		err := l.strategy(ctx, l, t)
		race := raceOf(err)
		if race == "" || attempt == maxAttempts {
			return err
		}
		retries.Add(ctx, 1, metric.WithAttributes(attribute.String("ledger.strategy", l.name), attribute.String("reason", race)))
		pause := platform.Jitter(min(time.Millisecond<<min(attempt, 6), 50*time.Millisecond))
		select {
		case <-ctx.Done():
			return err
		case <-time.After(pause):
		}
	}
}

// errStale means that an account changed after the optimistic strategy read it.
const errStale = pgxx.Outcome("the account changed meanwhile")

// raceOf names the race behind an error, or returns "" when trying again
// would not help.
func raceOf(err error) string {
	if errors.Is(err, errStale) {
		return "stale_version"
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code {
		case "40001":
			return "serialization_failure"
		case "40P01":
			return "deadlock"
		}
	}
	return ""
}
