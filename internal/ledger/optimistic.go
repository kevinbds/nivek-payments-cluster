package ledger

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
)

// optimistic reads without locking, like naive, but writes only if the
// version it read is still there. When it is not, the whole transfer starts
// again (l.post) from a fresh read.
//
// Good when collisions are rare or the computation between reading and
// writing is long. On an account that every payment touches, such as the
// fees, most of the work is thrown away: watch the metric ledger.retries.
func optimistic(ctx context.Context, l *Ledger, t transfer) error {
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
	return l.write(ctx, t, pgx.TxOptions{}, func(tx *outbox.Tx) error {
		for _, a := range after {
			tx.Later(`update ledger.accounts set balance = $2, version = $3, updated_at = now()
				where id = $1 and version = $3 - 1`, a.id, a.balance, a.version).Exec(orElse(errStale))
		}
		return nil
	})
}
