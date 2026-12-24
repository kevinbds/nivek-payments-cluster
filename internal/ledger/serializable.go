package ledger

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
)

// serializable has the same statements as the mistake in naive.go, inside a
// transaction that asks for SERIALIZABLE. Postgres watches what each
// transaction read, and aborts one of two that could not have run one after
// the other (SQLSTATE 40001). l.post starts the aborted one again.
//
// Good when the rule spans many rows and no single lock covers it. Every
// transaction that takes part must use this level and must be ready to retry.
//
// The browser has one Postgres session, so transactions already run one after
// the other and the abort never happens there. It does on Linux.
func serializable(ctx context.Context, l *Ledger, t transfer) error {
	return l.write(ctx, t, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx *outbox.Tx) error {
		for _, leg := range t.legs {
			a, err := read(ctx, tx, "select id, kind, balance, version from ledger.accounts where id = $1", leg.account)
			if err != nil {
				return err
			}
			if a, err = a.add(leg.amount); err != nil {
				return err
			}
			tx.Later("update ledger.accounts set balance = $2, version = $3, updated_at = now() where id = $1", a.id, a.balance, a.version)
		}
		return nil
	})
}
