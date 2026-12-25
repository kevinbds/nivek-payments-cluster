package cdc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// lease is a row that expires. Advisory locks belong to a session, and in the
// browser all pods share one, so they would exclude nobody. The clock is the
// one of the database, the same for every pod.
type lease struct {
	pool   *pgxpool.Pool
	name   string
	holder string
	ttl    time.Duration
	epoch  int64
}

// errLost means that another replica took over.
var errLost = errors.New("the lease belongs to another replica")

// acquire returns the saved position, or errLost while someone else holds it.
func (l *lease) acquire(ctx context.Context) (pos int64, err error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	err = l.pool.QueryRow(ctx, `insert into cdc.offsets as o (name, holder, epoch, leased_until) values ($1, $2, 1, now() + $3 * interval '1 millisecond')
		on conflict (name) do update set holder = excluded.holder, epoch = o.epoch + 1, leased_until = excluded.leased_until
		where o.leased_until < now() returning epoch, pos`, l.name, l.holder, l.ttl.Milliseconds()).Scan(&l.epoch, &pos)
	if errors.Is(err, pgx.ErrNoRows) {
		err = errLost
	}
	return pos, err
}

// save renews the lease and, in the same statement, records the position and
// trims what is already in the queue. Without the lease nothing happens.
func (l *lease) save(ctx context.Context, pos int64) (trimmed int64, err error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	var held bool
	err = l.pool.QueryRow(ctx, `with held as (
			update cdc.offsets set pos = greatest(pos, $3), leased_until = now() + $4 * interval '1 millisecond' where name = $1 and epoch = $2 returning pos
		), trimmed as (delete from cdc.change_log where pos <= (select pos from held) returning 1)
		select (select count(*) from held) = 1, (select count(*) from trimmed)`, l.name, l.epoch, pos, l.ttl.Milliseconds()).Scan(&held, &trimmed)
	if err == nil && !held {
		err = errLost
	}
	return trimmed, err
}

// release lets another replica start right away after a clean stop.
func (l *lease) release(ctx context.Context) error {
	_, err := l.pool.Exec(ctx, `update cdc.offsets set leased_until = '-infinity' where name = $1 and epoch = $2`, l.name, l.epoch)
	return err
}
