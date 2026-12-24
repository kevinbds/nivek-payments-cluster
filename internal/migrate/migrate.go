// Package migrate applies db/migrations in order. Any number of pods may run
// it at the same time.
//
// Usage: payments-cluster migrate [--serve=false]. The pod is alive while it
// migrates, ready after the last migration, and then idle, which is what a
// Deployment needs. With --serve=false it exits instead, as a Job does.
package migrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"slices"
	"strconv"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/db"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
)

func init() { service.Register("migrate", run) }

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("migrate", flag.ContinueOnError)
	serve := flags.Bool("serve", true, "answer the probes and stay up after migrating")
	if err := flags.Parse(args); err != nil {
		return err
	}
	pool, err := pgxx.Open(ctx, "migrate")
	if err != nil {
		return err
	}
	defer pool.Close()
	up := func(ctx context.Context) error {
		applied, err := Up(ctx, pool, db.Migrations)
		if err == nil {
			slog.Info("schema is up to date", "applied", applied)
		}
		return err
	}
	if !*serve {
		return up(ctx)
	}

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	var done atomic.Bool
	failed := make(chan error, 1)
	go func() {
		err := up(ctx)
		done.Store(err == nil)
		if err != nil {
			stop()
		}
		failed <- err
	}()
	err = service.ServeHTTP(ctx, platform.PortHTTP, nil, func(context.Context) error {
		if !done.Load() {
			return errors.New("migrating")
		}
		return nil
	})
	stop()
	return errors.Join(err, <-failed)
}

type migration struct {
	version  int
	name     string
	checksum string
	sql      string
}

// load reads the files, ordered by number.
func load(files fs.FS) ([]migration, error) {
	names, err := fs.Glob(files, "migrations/*.sql")
	if err != nil {
		return nil, err
	}
	var all []migration
	for _, path := range names {
		name := path[len("migrations/"):]
		if len(name) < 6 || name[4] != '_' {
			return nil, fmt.Errorf("migration %s: the name must be NNNN_name.sql", name)
		}
		version, err := strconv.Atoi(name[:4])
		if err != nil {
			return nil, fmt.Errorf("migration %s: %w", name, err)
		}
		sql, err := fs.ReadFile(files, path)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(sql)
		all = append(all, migration{version, name, hex.EncodeToString(sum[:]), string(sql)})
	}
	slices.SortFunc(all, func(a, b migration) int { return a.version - b.version })
	for i := 1; i < len(all); i++ {
		if all[i].version == all[i-1].version {
			return nil, fmt.Errorf("migrations %s and %s have the same number", all[i-1].name, all[i].name)
		}
	}
	return all, nil
}

// lockKey is an arbitrary number that means "somebody is migrating".
const lockKey = 7205759403792

// Up applies every migration that is missing and returns how many it applied.
// Versions in the database that this binary does not know are left alone: they
// come from a newer release that is rolling out.
func Up(ctx context.Context, pool *pgxpool.Pool, files fs.FS) (int, error) {
	all, err := load(files)
	if err != nil {
		return 0, err
	}
	applied := 0
	for _, m := range all {
		did, err := apply(ctx, pool, m)
		if err != nil {
			return applied, fmt.Errorf("migration %s: %w", m.name, err)
		}
		if did {
			applied++
			slog.Info("migration applied", "name", m.name)
		}
	}
	return applied, nil
}

// apply runs one migration in one transaction. The lock belongs to the
// transaction, not to the session, because a pooler hands the session to
// somebody else in between.
func apply(ctx context.Context, pool *pgxpool.Pool, m migration) (did bool, err error) {
	err = pgxx.InTx(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		did = false
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1)", int64(lockKey)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `create table if not exists public.schema_migrations (
			version integer primary key, name text not null, checksum text not null, applied_at timestamptz not null default now())`); err != nil {
			return err
		}
		var checksum string
		err := tx.QueryRow(ctx, "select checksum from public.schema_migrations where version = $1", m.version).Scan(&checksum)
		if err == nil {
			if checksum != m.checksum {
				return errors.New("the file changed after it was applied; write a new migration instead")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// The simple protocol is the one that accepts many statements at once.
		if _, err := tx.Conn().PgConn().Exec(ctx, m.sql).ReadAll(); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "insert into public.schema_migrations (version, name, checksum) values ($1, $2, $3)", m.version, m.name, m.checksum); err != nil {
			return err
		}
		did = true
		return nil
	})
	return did && err == nil, err
}

// Wait blocks until the database has every migration this binary was built
// with, so a service never starts against half a schema.
func Wait(ctx context.Context, pool *pgxpool.Pool) error {
	all, err := load(db.Migrations)
	if err != nil {
		return err
	}
	versions := make([]int, len(all))
	for i, m := range all {
		versions[i] = m.version
	}
	never := func(error) bool { return false }
	return platform.WaitFor(ctx, "migrations", never, func() error {
		var found int
		err := pool.QueryRow(ctx, "select count(*) from public.schema_migrations where version = any($1)", versions).Scan(&found)
		if err == nil && found < len(all) {
			err = fmt.Errorf("%d of %d applied", found, len(all))
		}
		return err
	})
}
