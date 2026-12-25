// Package ledger is the ledger service: double entry bookkeeping for approved
// payments.
//
// Each payment becomes one transfer with entries that add up to zero: the
// customer's wallet pays, the merchant receives, the platform keeps a fee.
// The database enforces the sum at commit, forbids editing entries and
// refuses a wallet below zero (db/migrations/0002_ledger.sql).
//
// Entries are the truth; the balance of an account is a copy of their sum,
// kept so that reading it is cheap. Keeping that copy right while several
// pods change the same account is the hard part, and there is more than one
// way: LEDGER_STRATEGY chooses the file naive.go, atomic.go, optimistic.go,
// pessimistic.go or serializable.go. docs/concurrency.md compares them.
package ledger

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"uuid"
)

var (
	meter        = otel.Meter("github.com/kevinbds/nivek-payments-cluster/internal/ledger")
	transfers, _ = meter.Int64Counter("ledger.transfers", metric.WithDescription("Transfers by status"))
	retries, _   = meter.Int64Counter("ledger.retries", metric.WithDescription("Attempts to post that lost a race and started again"))
	posting, _   = meter.Float64Histogram("ledger.post.duration", metric.WithUnit("s"), metric.WithDescription("Time to post a transfer, retries included"),
		metric.WithExplicitBucketBoundaries(.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5))
)

// Ledger posts transfers.
type Ledger struct {
	pool       *pgxpool.Pool
	box        *outbox.Box
	name       string
	strategy   strategy
	feePoints  int64 // hundredths of a percent
	opening    int64
	dedup      bool
	shuffled   bool
	attributes metric.MeasurementOption
}

// New reads the variables documented in service.go.
func New(pool *pgxpool.Pool, queue *natsx.Client) (*Ledger, error) {
	l := &Ledger{pool: pool, box: outbox.NewBox(outbox.Ledger), name: platform.Env("LEDGER_STRATEGY", "atomic"),
		dedup: platform.Env("LAB_DISABLE_DEDUP", "false") != "true", shuffled: platform.Env("LAB_SHUFFLE_LOCKS", "false") == "true"}
	l.box.Connect(queue)
	var ok bool
	if l.strategy, ok = strategies[l.name]; !ok {
		return nil, fmt.Errorf("LEDGER_STRATEGY=%q: choose naive, atomic, optimistic, pessimistic or serializable", l.name)
	}
	var err error
	fee, opening := platform.Env("LEDGER_FEE_POINTS", "250"), platform.Env("LEDGER_OPENING_BALANCE", "1000000")
	if l.feePoints, err = strconv.ParseInt(fee, 10, 64); err != nil || l.feePoints < 0 || l.feePoints > 10_000 {
		return nil, fmt.Errorf("LEDGER_FEE_POINTS=%q: choose a whole number from 0 to 10000", fee)
	}
	if l.opening, err = strconv.ParseInt(opening, 10, 64); err != nil || l.opening < 0 {
		return nil, fmt.Errorf("LEDGER_OPENING_BALANCE=%q: choose a whole number of minor units, zero or more", opening)
	}
	l.attributes = metric.WithAttributes(attribute.String("ledger.strategy", l.name))
	if l.name == "naive" {
		slog.Warn("lab: the naive strategy loses balance updates when two transfers meet")
	}
	if !l.dedup {
		slog.Warn("lab: deduplication is off, a message delivered twice moves the money twice")
	}
	if l.shuffled {
		slog.Warn("lab: accounts are locked in random order, transfers can deadlock")
	}
	return l, nil
}

// transfer moves money between accounts.
type transfer struct {
	id        string
	key       string // the same key is never posted twice
	paymentID string
	currency  string
	legs      []leg
}

// leg is one side of a transfer. A negative amount leaves the account.
type leg struct {
	account string
	amount  int64
}

const (
	errRepeated = pgxx.Outcome("already posted")
	errFunds    = pgxx.Outcome("insufficient_funds")
)

// OnApproved handles payments.approved.
func (l *Ledger) OnApproved(ctx context.Context, m natsx.Message) (err error) {
	var p payments.DecidedEvent
	if err := json.Unmarshal(m.Data, &p); err != nil {
		return natsx.Permanent(err)
	}
	if _, err := uuid.Parse(p.PaymentID); err != nil {
		return natsx.Permanent(fmt.Errorf("payment_id %q: %w", p.PaymentID, err))
	}
	if p.Amount <= 0 || p.CustomerID == "" || p.MerchantID == "" || p.Currency == "" {
		return natsx.Permanent(errors.New("the payment is incomplete"))
	}
	ctx, end := payments.Span(ctx, "ledger.post", attribute.String("payment.id", p.PaymentID), attribute.String("ledger.strategy", l.name))
	defer func() { end(err) }()

	t := l.plan(p)
	if err := l.open(ctx, p); err != nil {
		return fmt.Errorf("open accounts: %w", err)
	}
	start := time.Now()
	err = l.post(ctx, t)
	took := time.Since(start).Seconds()
	posting.Record(ctx, took, l.attributes)
	switch {
	case err == nil:
		count(ctx, "posted")
		payments.Log(ctx, "money moved", "payment_id", p.PaymentID, "amount", p.Amount, "currency", p.Currency, "strategy", l.name, "seconds", took)
	case errors.Is(err, errRepeated):
		return nil
	case errors.Is(err, errFunds):
		return l.reject(ctx, t, errFunds.Error())
	}
	return err
}

func count(ctx context.Context, status string) {
	transfers.Add(ctx, 1, metric.WithAttributes(attribute.String("ledger.transfer.status", status)))
}

// plan decides who pays and who receives.
func (l *Ledger) plan(p payments.DecidedEvent) transfer {
	fee := p.Amount * l.feePoints / 10_000
	amounts := map[string]int64{
		walletOf(p):   -p.Amount,
		merchantOf(p): p.Amount - fee,
		feesOf(p):     fee,
	}
	t := transfer{id: uuid.NewV7().String(), key: p.PaymentID, paymentID: p.PaymentID, currency: p.Currency}
	if !l.dedup {
		t.key = t.id // unique every time, so it protects nothing
	}
	for account, amount := range amounts {
		if amount != 0 {
			t.legs = append(t.legs, leg{account, amount})
		}
	}
	// Every transfer locks its accounts in the same order, so two of them can
	// wait for each other in one direction only. Without this line the order
	// is the one of a Go map, which is random: that is how deadlocks are born.
	if !l.shuffled {
		slices.SortFunc(t.legs, func(a, b leg) int { return cmp.Compare(a.account, b.account) })
	}
	return t
}

func walletOf(p payments.DecidedEvent) string   { return "customer:" + p.CustomerID + ":" + p.Currency }
func merchantOf(p payments.DecidedEvent) string { return "merchant:" + p.MerchantID + ":" + p.Currency }
func feesOf(p payments.DecidedEvent) string     { return "fees:platform:" + p.Currency }

// open creates the accounts of a payment that do not exist yet. A new wallet
// starts with money, which comes from the cash account in a transfer like any
// other.
func (l *Ledger) open(ctx context.Context, p payments.DecidedEvent) error {
	wallet, cash := walletOf(p), "cash:bank:"+p.Currency
	ids := []string{cash, wallet, feesOf(p), merchantOf(p)} // sorted, see plan
	var found int
	if err := l.pool.QueryRow(ctx, "select count(*) from ledger.accounts where id = any($1)", ids).Scan(&found); err != nil || found == len(ids) {
		return err
	}
	return l.box.InTx(ctx, l.pool, pgx.TxOptions{}, func(tx *outbox.Tx) error {
		created := false
		for i, owner := range []string{"bank", p.CustomerID, "platform", p.MerchantID} {
			tag, err := tx.Exec(ctx, "insert into ledger.accounts (id, kind, owner, currency) values ($1, split_part($1, ':', 1), $2, $3) on conflict do nothing", ids[i], owner, p.Currency)
			if err != nil {
				return err
			}
			created = created || ids[i] == wallet && tag.RowsAffected() == 1
		}
		if !created || l.opening == 0 {
			return nil
		}
		t := transfer{id: uuid.NewV7().String(), key: "opening:" + wallet, currency: p.Currency, legs: []leg{{cash, -l.opening}, {wallet, l.opening}}}
		tx.Later("insert into ledger.transfers (id, dedup_key, kind, status, currency) values ($1, $2, 'opening', 'posted', $3)", t.id, t.key, t.currency)
		for _, leg := range t.legs {
			tx.Later("update ledger.accounts set balance = balance + $2, version = version + 1, updated_at = now() where id = $1", leg.account, leg.amount)
		}
		enter(tx, t)
		return nil
	})
}

// reject remembers that a payment was refused and tells the processor.
func (l *Ledger) reject(ctx context.Context, t transfer, reason string) error {
	err := l.box.InTx(ctx, l.pool, pgx.TxOptions{}, func(tx *outbox.Tx) error {
		tx.Later(`insert into ledger.transfers (id, dedup_key, payment_id, kind, status, reason, currency)
			values ($1, $2, $3, 'payment', 'rejected', $4, $5) on conflict (dedup_key) do nothing`, t.id, t.key, t.paymentID, reason, t.currency).Exec(orElse(errRepeated))
		return tx.Emit(ctx, outbox.Event{Aggregate: t.paymentID, Subject: payments.SubjectLedgerRejected,
			Body: payments.LedgerEvent{PaymentID: t.paymentID, Status: "rejected", Reason: reason}})
	})
	if errors.Is(err, errRepeated) {
		return nil
	}
	if err == nil {
		count(ctx, "rejected")
		payments.Log(ctx, "transfer refused", "payment_id", t.paymentID, "reason", reason)
	}
	return err
}
