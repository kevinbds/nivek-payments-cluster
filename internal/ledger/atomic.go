package ledger

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
)

// atomic lets the database do the sum. An UPDATE locks the row, and if it had
// to wait it looks at the newest version before computing, so there is no gap
// between reading and writing. The condition refuses to overdraw a wallet in
// the same step.
//
// The best choice when the change can be written as an expression.
func atomic(ctx context.Context, l *Ledger, t transfer) error {
	return l.write(ctx, t, pgx.TxOptions{}, func(tx *outbox.Tx) error {
		for _, leg := range t.legs {
			tx.Later(`update ledger.accounts set balance = balance + $2, version = version + 1, updated_at = now()
				where id = $1 and (kind <> 'customer' or balance + $2 >= 0)`, leg.account, leg.amount).Exec(orElse(errFunds))
		}
		return nil
	})
}
