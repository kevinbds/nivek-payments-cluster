package cdc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/cdc/event"
)

// triggerLog is the Source over cdc.change_log. Not safe for concurrent use.
type triggerLog struct {
	pool   *pgxpool.Pool
	tables []string // schema.table

	attached bool
	barrier  barrier
}

// barrier proves that positions up to pos are final once every transaction
// below xid is over.
type barrier struct {
	pos int64
	xid uint64
}

func (s *triggerLog) Read(ctx context.Context, after int64, limit int) (records []Record, next int64, waiting bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	safe := after
	for {
		// The check comes before the read, so the read sees every commit that
		// the check counted on.
		if s.barrier.pos > safe {
			var over bool
			if err := s.pool.QueryRow(ctx, `select pg_snapshot_xmin(pg_current_snapshot()) >= $1::text::xid8`, fmt.Sprint(s.barrier.xid)).Scan(&over); err != nil {
				return nil, after, false, err
			}
			if over {
				safe = s.barrier.pos
			}
		}
		rows, err := s.fetch(ctx, after, limit)
		if err != nil {
			return nil, after, false, err
		}
		n, next := settled(rows, after, safe)
		if n == len(rows) && len(rows) < limit {
			next = max(next, safe) // the end of the log may be a hole too
		}
		if n > 0 || len(rows) == 0 || s.barrier.pos >= rows[0].Source.LSN {
			return rows[:n], next, n == 0 && len(rows) > 0, s.fractional(ctx, rows[:n])
		}
		// A hole right at the start. Most holes are rollbacks that are already
		// over, so try once more before giving up until the next call.
		if err := s.raise(ctx); err != nil {
			return nil, after, false, err
		}
	}
}

// settled counts the changes that can go: no position before them can still
// appear. Everything up to safe is final, and after that only a run without
// holes is.
func settled(rows []Record, after, safe int64) (n int, next int64) {
	next = after
	for _, r := range rows {
		if r.Source.LSN > safe && r.Source.LSN != max(next, safe)+1 {
			break
		}
		next = r.Source.LSN
		n++
	}
	return n, next
}

func (s *triggerLog) fetch(ctx context.Context, after int64, limit int) ([]Record, error) {
	rows, err := s.pool.Query(ctx, `select pos, xid::text, schema_name, table_name, op, before::text, after::text, coalesce(traceparent, ''), at
		from cdc.change_log where pos > $1 order by pos limit $2`, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (r Record, err error) {
		var before, now *string
		var at time.Time
		err = row.Scan(&r.Source.LSN, &r.Source.TxID, &r.Source.Schema, &r.Source.Table, &r.Op, &before, &now, &r.Traceparent, &at)
		if before != nil {
			r.Before = []byte(*before)
		}
		if now != nil {
			r.After = []byte(*now)
		}
		r.TsMS = at.UnixMilli()
		return r, err
	})
}

// raise puts a new barrier. The two statements must run in this order: a
// position handed out before the first belongs to a transaction that had its
// id before the second.
func (s *triggerLog) raise(ctx context.Context) error {
	var b barrier
	if err := s.pool.QueryRow(ctx, `select last_value from cdc.change_log_pos_seq`).Scan(&b.pos); err != nil {
		return err
	}
	var xid string
	if err := s.pool.QueryRow(ctx, `select pg_current_xact_id()::text`).Scan(&xid); err != nil {
		return err
	}
	if _, err := fmt.Sscan(xid, &b.xid); err != nil {
		return err
	}
	s.barrier = b
	return nil
}

func (s *triggerLog) fractional(ctx context.Context, records []Record) error {
	if len(records) == 0 {
		return nil
	}
	rows, err := s.pool.Query(ctx, `select n.nspname || '.' || c.relname, array_agg(a.attname::text order by a.attnum)
		from cdc.tables t join pg_namespace n on n.nspname = t.schema_name join pg_class c on c.relnamespace = n.oid and c.relname = t.table_name
		join pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
		where a.atttypid in ('float4'::regtype, 'float8'::regtype, 'numeric'::regtype) group by 1`)
	if err != nil {
		return err
	}
	columns := map[string][]string{}
	var table string
	var list []string
	if _, err := pgx.ForEachRow(rows, []any{&table, &list}, func() error { columns[table], list = list, nil; return nil }); err != nil {
		return err
	}
	for i := range records {
		records[i].Source.Fractional = columns[records[i].Source.Schema+"."+records[i].Source.Table]
	}
	return nil
}

// snapshotRows is small because a chunk locks its rows while it runs.
const snapshotRows = 500

func (s *triggerLog) Prepare(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	if !s.attached {
		if err := s.attach(ctx); err != nil {
			return true, err
		}
		s.attached = true
	}
	var copied *int
	if err := s.pool.QueryRow(ctx, `select cdc.snapshot_chunk($1)`, snapshotRows).Scan(&copied); err != nil {
		return true, fmt.Errorf("snapshot: %w", err)
	}
	return copied != nil, nil
}

func (s *triggerLog) Restart(ctx context.Context, after int64) error {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// The copy must see the changes that have a position from before, so their
		// transactions end first and new ones wait. As in cdc.attach.
		if _, err := tx.Exec(ctx, `set local lock_timeout = 2000`); err != nil {
			return err
		}
		for _, name := range s.tables {
			schema, table, _ := strings.Cut(name, ".")
			if _, err := tx.Exec(ctx, `lock table `+pgx.Identifier{schema, table}.Sanitize()+` in share mode`); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `update cdc.tables set snapshot_key = null, snapshot_done = false`); err != nil {
			return err
		}
		// The clock is above every position, as when the log was created.
		if _, err := tx.Exec(ctx, `select setval('cdc.change_log_pos_seq', greatest(last_value, $1, (extract(epoch from clock_timestamp()) * 1000000)::bigint))
			from cdc.change_log_pos_seq`, after); err != nil {
			return err
		}
		// Up to that position the log goes away unread. The copy has everything in
		// it but the deletes.
		_, err := tx.Exec(ctx, `insert into cdc.change_log (schema_name, table_name, op, before, traceparent)
			select schema_name, table_name, op, before, traceparent from cdc.change_log where op = 'd' and pos <= $1 order by pos`, after)
		return err
	})
}

func (s *triggerLog) Knows(ctx context.Context, c event.Change) (yes bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	// Either its row is still there, or a reader saved its position. The sequence
	// proves nothing: after a crash Postgres skips up to 32 positions.
	err = s.pool.QueryRow(ctx, `select exists (select from cdc.change_log where pos = $1 and floor(extract(epoch from at) * 1000) = $2::bigint)
		or exists (select from cdc.offsets where pos >= $1)`, c.Source.LSN, c.TsMS).Scan(&yes)
	return yes, err
}

// attach makes the captured tables match the configuration.
func (s *triggerLog) attach(ctx context.Context) error {
	var errs []error
	for _, name := range s.tables {
		schema, table, _ := strings.Cut(name, ".")
		if _, err := s.pool.Exec(ctx, `select cdc.attach($1, $2)`, schema, table); err != nil {
			errs = append(errs, err)
		}
	}
	_, err := s.pool.Exec(ctx, `select cdc.detach(schema_name, table_name) from cdc.tables where schema_name || '.' || table_name <> all(coalesce($1::text[], '{}'))`, s.tables)
	return errors.Join(append(errs, err)...)
}
