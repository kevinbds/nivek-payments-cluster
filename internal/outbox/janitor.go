package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Janitor deletes published events after a while and, when Postgres has no
// autovacuum, does its work too. The browser has a single process and no
// background workers: without this, dead rows would pile up and the planner
// would never have statistics.
type Janitor struct {
	Pool   *pgxpool.Pool
	Keep   time.Duration // how long a published event stays visible
	Vacuum []string      // tables updated all the time
}

// Run cleans until ctx ends.
func (j *Janitor) Run(ctx context.Context) {
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			// The next pass goes on where a slow one stops, or a lost connection.
			pass, cancel := context.WithTimeout(ctx, 5*time.Minute)
			if err := j.Clean(pass); err != nil && ctx.Err() == nil {
				slog.Warn("outbox cleaning failed", "err", err)
			}
			cancel()
		}
	}
}

// Clean does one pass.
func (j *Janitor) Clean(ctx context.Context) error {
	const batch = 2000 // short statements, so nobody waits long for the session
	for _, table := range []string{Payments, Ledger} {
		for {
			tag, err := j.Pool.Exec(ctx, `delete from `+table+` where id in (
				select id from `+table+` where not waiting and published_at < now() - $1 * interval '1 millisecond' limit $2 for update skip locked)`, j.Keep.Milliseconds(), batch)
			if err != nil {
				return err
			}
			if tag.RowsAffected() < batch {
				break
			}
		}
	}
	var automatic bool
	if err := j.Pool.QueryRow(ctx, "select exists (select from pg_stat_activity where backend_type = 'autovacuum launcher')").Scan(&automatic); err != nil || automatic {
		return err
	}
	for _, table := range j.Vacuum {
		if _, err := j.Pool.Exec(ctx, "vacuum (analyze) "+table); err != nil {
			return err
		}
	}
	return nil
}
