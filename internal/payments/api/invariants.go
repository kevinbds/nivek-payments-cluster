package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var (
	meter          = otel.Meter("github.com/kevinbds/nivek-payments-cluster/internal/payments/api")
	lostUpdates, _ = meter.Int64Gauge("ledger.updates.lost", metric.WithDescription("Entries whose effect is missing from the balance of their account"))
	violated, _    = meter.Int64Gauge("invariants.violated", metric.WithDescription("Invariants that do not hold right now"))
)

// report says whether what must always be true is true. With every
// protection on, violations is empty no matter what crashes.
type report struct {
	OK         bool           `json:"ok"`
	Violations []string       `json:"violations"`
	Ledger     []ledgerReport `json:"ledger"`         // one per currency, because amounts of two currencies do not add up
	Accounts   []wrongAccount `json:"wrong_accounts"` // the worst ones
	// DoublePostings counts the transfers beyond the first of a payment.
	DoublePostings int64 `json:"double_postings"`
	// RepeatedKeys counts the payments beyond the first of an idempotency key.
	RepeatedKeys int64 `json:"repeated_keys"`
	// StuckPayments stopped before a final status long ago with no event of
	// theirs in the outbox: the event was lost, or a consumer is down.
	StuckPayments int64     `json:"stuck_payments"`
	At            time.Time `json:"at"`
	TookMS        int64     `json:"took_ms"`
}

type ledgerReport struct {
	Currency string `json:"currency"`
	Accounts int64  `json:"accounts"`
	Entries  int64  `json:"entries"`
	// EntriesSum is zero in any double entry ledger. The database enforces it
	// per transfer.
	EntriesSum int64 `json:"entries_sum"`
	// WrongBalances counts accounts whose balance is not the sum of their
	// entries, and Difference adds up how far they are, without sign.
	WrongBalances int64 `json:"wrong_balances"`
	Difference    int64 `json:"difference"`
	// Every update writes version = version it read + 1, so an account with
	// more entries than its version had updates overwritten: exactly that many.
	LostDebits      int64 `json:"lost_debits"`
	LostCredits     int64 `json:"lost_credits"`
	NegativeWallets int64 `json:"negative_wallets"`
}

type wrongAccount struct {
	ID          string `json:"id"`
	Balance     int64  `json:"balance"`
	EntriesSum  int64  `json:"entries_sum"`
	Difference  int64  `json:"difference"`
	LostUpdates int64  `json:"lost_updates"`
}

// ledgerQuery reads the entries once. A single statement sees a single
// moment, so transfers being committed right now cannot look like damage.
const ledgerQuery = `
with sums as (
	select account_id, count(*) as n, sum(amount)::bigint as total from ledger.entries group by account_id),
checked as materialized (
	select a.id, a.kind, a.currency, a.balance, coalesce(s.n, 0) as entries, coalesce(s.total, 0) as total, coalesce(s.n, 0) - a.version as lost
	from ledger.accounts a left join sums s on s.account_id = a.id),
per_currency as (
	select currency, count(*) as accounts, sum(entries)::bigint as entries, sum(total)::bigint as entries_sum,
		count(*) filter (where balance <> total) as wrong_balances, sum(abs(balance - total))::bigint as difference,
		coalesce(sum(lost) filter (where kind = 'customer'), 0)::bigint as lost_debits,
		coalesce(sum(lost) filter (where kind <> 'customer'), 0)::bigint as lost_credits,
		count(*) filter (where kind = 'customer' and balance < 0) as negative_wallets
	from checked group by currency order by currency),
worst as (
	select id, balance, total as entries_sum, balance - total as difference, lost as lost_updates
	from checked where balance <> total or lost <> 0 order by abs(balance - total) desc, id limit 20)
select (select coalesce(json_agg(p), '[]') from per_currency p)::text, (select coalesce(json_agg(w), '[]') from worst w)::text`

const paymentsQuery = `
select
	(select count(*) - count(distinct payment_id) from ledger.transfers where payment_id is not null and status = 'posted'),
	(select count(*) - count(distinct idempotency_key) from payments.payments),
	(select count(*) from payments.payments p
	 where status in ('received', 'scored', 'approved') and updated_at < now() - interval '30 seconds'
	   and not exists (select from payments.outbox o where o.aggregate_id = p.id::text and o.waiting)
	   and not exists (select from ledger.outbox o where o.aggregate_id = p.id::text and o.waiting))`

func check(ctx context.Context, pool *pgxpool.Pool) (*report, error) {
	r := &report{Violations: []string{}, At: time.Now().UTC()}
	var ledger, accounts string
	if err := pool.QueryRow(ctx, ledgerQuery).Scan(&ledger, &accounts); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(ledger), &r.Ledger); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(accounts), &r.Accounts); err != nil {
		return nil, err
	}
	if err := pool.QueryRow(ctx, paymentsQuery).Scan(&r.DoublePostings, &r.RepeatedKeys, &r.StuckPayments); err != nil {
		return nil, err
	}
	r.TookMS = time.Since(r.At).Milliseconds()

	var sum, wrong, lost, negative int64
	for _, l := range r.Ledger {
		sum += max(l.EntriesSum, -l.EntriesSum)
		wrong += l.WrongBalances
		lost += l.LostDebits + l.LostCredits
		negative += l.NegativeWallets
	}
	for _, v := range []struct {
		name  string
		count int64
	}{
		{"entries_do_not_add_up_to_zero", sum},
		{"balance_differs_from_entries", wrong},
		{"lost_updates", lost},
		{"negative_wallet", negative},
		{"payment_posted_twice", r.DoublePostings},
		{"payment_created_twice", r.RepeatedKeys},
		{"payment_stuck", r.StuckPayments},
	} {
		if v.count != 0 {
			r.Violations = append(r.Violations, v.name)
		}
	}
	r.OK = len(r.Violations) == 0
	return r, nil
}

// auditPause is how long nobody checks again, in multiples of what the check
// took. It reads every entry, and in the browser everybody else waits for it:
// the two replicas of deploy/base together may use a tenth of the time.
const auditPause = 20

// auditor shares one report between callers.
type auditor struct {
	pool *pgxpool.Pool

	turn  chan struct{} // holds a value while somebody checks; it guards the rest
	last  *report
	until time.Time
}

func (a *auditor) get(ctx context.Context) (*report, error) {
	select {
	case a.turn <- struct{}{}:
		defer func() { <-a.turn }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if a.last != nil && time.Now().Before(a.until) {
		return a.last, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	start := time.Now()
	r, err := check(ctx, a.pool)
	if err != nil {
		return nil, err
	}
	a.last, a.until = r, time.Now().Add(auditPause*time.Since(start))
	var debits, credits int64
	for _, l := range r.Ledger {
		debits, credits = debits+l.LostDebits, credits+l.LostCredits
	}
	lostUpdates.Record(ctx, debits, metric.WithAttributes(attribute.String("ledger.entry", "debit")))
	lostUpdates.Record(ctx, credits, metric.WithAttributes(attribute.String("ledger.entry", "credit")))
	violated.Record(ctx, int64(len(r.Violations)))
	return r, nil
}

// watch keeps the metrics fresh when nobody asks for the report. The pause
// also follows a check that failed, because it may have been as long.
func (a *auditor) watch(ctx context.Context, every time.Duration) {
	for wait := every; ; {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		start := time.Now()
		if _, err := a.get(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("invariants not checked", "err", err)
		}
		wait = max(every, auditPause*time.Since(start))
	}
}

func (s *Server) getInvariants(w http.ResponseWriter, r *http.Request) {
	report, err := s.audit.get(r.Context())
	if err != nil {
		broken(w, r, err)
		return
	}
	answer(w, http.StatusOK, report)
}
