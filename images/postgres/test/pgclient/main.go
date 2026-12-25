// Command pgclient uses the postgres pod the way the services do, through
// internal/pgxx. DATABASE_URL may point to any Postgres, so the same checks run
// against a normal server.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
)

var commands = map[string]func(context.Context, *pgxpool.Pool, []string) error{"check": check, "race": race, "write": write, "bench": bench}

func main() {
	log.SetFlags(0)
	log.SetOutput(os.Stdout)
	ctx := context.Background()
	pool, err := pgxx.Open(ctx, "pgclient")
	if err != nil {
		log.Fatal(err)
	}
	if err := commands[os.Args[1]](ctx, pool, os.Args[2:]); err != nil {
		log.Fatal(err)
	}
	pool.Close()
	log.Print("done")
}

func check(ctx context.Context, pool *pgxpool.Pool, _ []string) error {
	var name string
	if err := pool.QueryRow(ctx, "select current_setting('application_name')").Scan(&name); err != nil || name != "pgclient" {
		return fmt.Errorf("application_name is %q: %w", name, err)
	}

	big := strings.Repeat("payments ", 300_000)
	var back string
	var at time.Time
	var list []int64
	err := pool.QueryRow(ctx, "select $1::text, $2::timestamptz, $3::bigint[]", big, time.Unix(1, 0), []int64{1, 1 << 60}).Scan(&back, &at, &list)
	if err != nil || back != big || at.Unix() != 1 || len(list) != 2 || list[1] != 1<<60 {
		return fmt.Errorf("values changed on the way: %w", err)
	}

	if _, err := pool.Exec(ctx, "drop table if exists checked"); err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, "create table checked(id int primary key)"); err != nil {
		return err
	}
	batch := &pgx.Batch{}
	for i := range 100 {
		batch.Queue("insert into checked values ($1)", i)
	}
	if err := pool.SendBatch(ctx, batch).Close(); err != nil {
		return err
	}
	// One bad statement undoes its whole batch.
	batch = &pgx.Batch{}
	batch.Queue("insert into checked values ($1)", 500)
	batch.Queue("insert into checked values ($1)", 1)
	if err := pool.SendBatch(ctx, batch).Close(); code(err) != "23505" {
		return fmt.Errorf("a duplicate in a batch gave %w", err)
	}
	var count int
	if err := pool.QueryRow(ctx, "select count(*) from checked").Scan(&count); err != nil || count != 100 {
		return fmt.Errorf("%d rows after the batches: %w", count, err)
	}

	// Too deep for the stack. That is an error of the statement, and the server lives on.
	if _, err := pool.Exec(ctx, "create or replace function deeper() returns int language plpgsql as 'begin return deeper(); end'"); err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, "select deeper()"); code(err) != "54001" {
		return fmt.Errorf("recursion without end gave %w", err)
	}
	// A normal server has room for this one.
	if _, err := pool.Exec(ctx, "select "+strings.Repeat("1+", 1000)+"1"); err != nil && code(err) != "54001" {
		return fmt.Errorf("a long expression gave %w", err)
	}

	// A context that ends in the middle of a transaction closes the connection. The pool must recover.
	short, cancel := context.WithCancel(ctx)
	defer cancel()
	tx, err := pool.Begin(short)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(short, "delete from checked"); err != nil {
		return err
	}
	cancel()
	_ = tx.Rollback(short)
	if err := pool.QueryRow(ctx, "select count(*) from checked").Scan(&count); err != nil || count != 100 {
		return fmt.Errorf("%d rows after a transaction that was abandoned: %w", count, err)
	}
	return nil
}

func code(err error) string {
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pg.Code
	}
	return ""
}

// race takes 1 from an account many times, from many goroutines, and prints
// how many debits had no effect.
func race(ctx context.Context, pool *pgxpool.Pool, args []string) error {
	mode, workers, each := args[0], number(args[1]), number(args[2])
	if _, err := pool.Exec(ctx, `create table if not exists account(name text primary key, balance int not null, version int not null default 0)`); err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, `insert into account values ($1, $2) on conflict (name) do update set balance = excluded.balance`, mode, workers*each); err != nil {
		return err
	}
	debit := map[string]func() error{
		"naive": func() error {
			var balance int
			if err := pool.QueryRow(ctx, "select balance from account where name = $1", mode).Scan(&balance); err != nil {
				return err
			}
			_, err := pool.Exec(ctx, "update account set balance = $2 where name = $1", mode, balance-1)
			return err
		},
		"locked": func() error {
			return pgxx.InTx(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
				var balance int
				if err := tx.QueryRow(ctx, "select balance from account where name = $1 for update", mode).Scan(&balance); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "update account set balance = $2 where name = $1", mode, balance-1)
				return err
			})
		},
		"atomic": func() error {
			_, err := pool.Exec(ctx, "update account set balance = balance - 1 where name = $1 and balance >= 1", mode)
			return err
		},
		"versioned": func() error {
			for {
				var balance, version int
				if err := pool.QueryRow(ctx, "select balance, version from account where name = $1", mode).Scan(&balance, &version); err != nil {
					return err
				}
				tag, err := pool.Exec(ctx, "update account set balance = $2, version = version + 1 where name = $1 and version = $3", mode, balance-1, version)
				if err != nil || tag.RowsAffected() == 1 {
					return err
				}
			}
		},
	}[mode]

	start := time.Now()
	if err := parallel(workers, workers*each, debit); err != nil {
		return err
	}
	took := time.Since(start)
	var left int
	if err := pool.QueryRow(ctx, "select balance from account where name = $1", mode).Scan(&left); err != nil {
		return err
	}
	log.Printf("lost %d of %d debits, %.2f ms each", left, workers*each, milliseconds(took)/float64(workers*each))
	return nil
}

// write commits numbered rows until the server dies, and says so after each one.
func write(ctx context.Context, pool *pgxpool.Pool, _ []string) error {
	if _, err := pool.Exec(ctx, "create table if not exists written(id int primary key, note text)"); err != nil {
		return err
	}
	var last, count int
	if err := pool.QueryRow(ctx, "select coalesce(max(id), 0), count(*) from written").Scan(&last, &count); err != nil {
		return err
	}
	if last != count {
		return fmt.Errorf("there are %d rows and the last one is %d", count, last)
	}
	log.Printf("found %d", last)
	for {
		last++
		if _, err := pool.Exec(ctx, "insert into written values ($1, repeat('x', $1 % 500))", last); err != nil {
			return err
		}
		log.Printf("wrote %d", last)
	}
}

func bench(ctx context.Context, pool *pgxpool.Pool, args []string) error {
	n := number(args[0])
	if _, err := pool.Exec(ctx, "create table if not exists bench(id bigserial primary key, note text)"); err != nil {
		return err
	}
	exec := func(sql string) func() error {
		return func() error { _, err := pool.Exec(ctx, sql); return err }
	}
	insert := exec("insert into bench(note) values ('x')")
	for _, b := range []struct {
		name    string
		workers int
		f       func() error
	}{
		{"select", 1, exec("select 1")},
		{"insert", 1, insert},
		{"insert, 4 connections", 4, insert},
		{"transaction with an insert", 1, func() error {
			return pgxx.InTx(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, "insert into bench(note) values ('y')")
				return err
			})
		}},
	} {
		start := time.Now()
		if err := parallel(b.workers, n, b.f); err != nil {
			return err
		}
		log.Printf("%s: %.2f ms", b.name, milliseconds(time.Since(start))/float64(n))
	}
	return nil
}

func parallel(workers, times int, f func() error) error {
	var group sync.WaitGroup
	failed := make(chan error, workers)
	for range workers {
		group.Go(func() {
			for range times / workers {
				if err := f(); err != nil {
					failed <- err
					return
				}
			}
		})
	}
	group.Wait()
	close(failed)
	return <-failed
}

func milliseconds(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func number(text string) int {
	n, err := strconv.Atoi(text)
	if err != nil {
		log.Fatal(err)
	}
	return n
}
