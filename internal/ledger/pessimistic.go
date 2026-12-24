package ledger

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
)

// pessimistic locks each account before reading it. Whoever comes second
// waits at the SELECT and then reads the new balance.
//
// Good when the new value needs logic that SQL cannot express and collisions
// are common. The price: the lock lives until the commit, and two transfers
// that lock the same accounts in opposite orders deadlock. Ledger.plan sorts
// them; LAB_SHUFFLE_LOCKS=true shows what happens without it.
func pessimistic(ctx context.Context, l *Ledger, t transfer) error {
	return l.write(ctx, t, pgx.TxOptions{}, func(tx *outbox.Tx) error {
		for _, leg := range t.legs {
			a, err := read(ctx, tx, "select id, kind, balance, version from ledger.accounts where id = $1 for update", leg.account)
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
