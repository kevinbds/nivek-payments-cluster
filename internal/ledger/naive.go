package ledger

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
)

// naive reads the balances, does the sum in Go and writes the result. It is
// what comes out of most first drafts, and it passes every test that runs
// one transfer at a time.
//
//	pod A: read 1000
//	pod B: read 1000
//	pod A: write 900
//	pod B: write 950      the 100 that A took never left the account
//
// The entries of both transfers are there, so the sum of the entries and the
// balance stop agreeing. GET /v1/invariants shows by how much.
//
// A transaction around everything does not fix it: under READ COMMITTED,
// the default, reading takes no lock and the second write still wins.
func naive(ctx context.Context, l *Ledger, t transfer) error {
	after := make([]account, len(t.legs))
	for i, leg := range t.legs {
		a, err := read(ctx, l.pool, "select id, kind, balance, version from ledger.accounts where id = $1", leg.account)
		if err != nil {
			return err
		}
		if after[i], err = a.add(leg.amount); err != nil {
			return err
		}
	}
	// Whatever another pod commits here is erased by the lines below.
	return l.write(ctx, t, pgx.TxOptions{}, func(tx *outbox.Tx) error {
		for _, a := range after {
			tx.Later("update ledger.accounts set balance = $2, version = $3, updated_at = now() where id = $1", a.id, a.balance, a.version)
		}
		return nil
	})
}
