//go:build !js

package migrate

import (
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/db"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
)

func files(contents map[string]string) fstest.MapFS {
	fs := fstest.MapFS{}
	for name, sql := range contents {
		fs["migrations/"+name] = &fstest.MapFile{Data: []byte(sql)}
	}
	return fs
}

func TestSeveralPodsMigrateAtOnce(t *testing.T) {
	testkit.Postgres(t)
	pool, err := pgxx.Open(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	// A service that started first must wait for the schema.
	ready := make(chan error, 1)
	go func() { ready <- Wait(t.Context(), pool) }()
	select {
	case err := <-ready:
		t.Fatal("Wait returned on an empty database", err)
	case <-time.After(200 * time.Millisecond):
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	total := 0
	for range 4 {
		wg.Go(func() {
			own, err := pgxx.Open(t.Context(), "test")
			if err != nil {
				t.Error(err)
				return
			}
			defer own.Close()
			n, err := Up(t.Context(), own, db.Migrations)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			total += n
			mu.Unlock()
		})
	}
	wg.Wait()
	all, err := load(db.Migrations)
	if err != nil {
		t.Fatal(err)
	}
	if total != len(all) {
		t.Fatalf("pods applied %d migrations together, want each of the %d once", total, len(all))
	}
	if err := <-ready; err != nil {
		t.Fatal(err)
	}
}

func TestMigrationRules(t *testing.T) {
	testkit.Postgres(t)
	ctx := t.Context()
	pool, err := pgxx.Open(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	if _, err := Up(ctx, pool, files(map[string]string{"0001_a.sql": "create table a (id int); insert into a values (1);"})); err != nil {
		t.Fatal(err)
	}
	// A migration that fails halfway leaves nothing behind.
	if _, err := Up(ctx, pool, files(map[string]string{
		"0001_a.sql": "create table a (id int); insert into a values (1);",
		"0002_b.sql": "create table b (id int); select broken;"})); err == nil {
		t.Fatal("a broken migration was accepted")
	}
	var b *string
	if err := pool.QueryRow(ctx, "select to_regclass('public.b')::text").Scan(&b); err != nil || b != nil {
		t.Fatalf("table b survived the rollback: %v %v", b, err)
	}
	// Editing history is refused.
	if _, err := Up(ctx, pool, files(map[string]string{"0001_a.sql": "create table a (id bigint);"})); err == nil || !strings.Contains(err.Error(), "changed after") {
		t.Fatalf("an edited migration was not refused: %v", err)
	}
	// A lower number that arrives later still runs, once.
	late := files(map[string]string{"0100_later.sql": "create table l (id int)"})
	if n, err := Up(ctx, pool, late); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	late["migrations/0050_early.sql"] = &fstest.MapFile{Data: []byte("create table e (id int)")}
	if n, err := Up(ctx, pool, late); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if n, err := Up(ctx, pool, late); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if _, err := load(files(map[string]string{"0001_a.sql": "", "0001_b.sql": ""})); err == nil {
		t.Fatal("two migrations with the same number were accepted")
	}
}
