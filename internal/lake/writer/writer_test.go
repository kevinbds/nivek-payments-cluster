//go:build !js

package writer

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/laketest"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// The whole service: changes arrive one by one, and the table does not keep a
// snapshot for each of them.
func TestRun(t *testing.T) {
	testkit.NATS(t)
	url := laketest.Store(t, nil)
	for k, v := range map[string]string{
		"LISTEN_HOST": loopback(), "S3_ENDPOINT": url, "AWS_ACCESS_KEY_ID": laketest.Credentials.AccessKey, "AWS_SECRET_ACCESS_KEY": laketest.Credentials.SecretKey,
		"AWS_REGION": laketest.Credentials.Region, "QUERY_URL": "http://127.0.0.1:1", "LAKE_BATCH_WAIT": "1ms",
		"LAKE_MAINTENANCE_EVERY": "50ms", "LAKE_SNAPSHOT_AGE": "1ms", "LAKE_SNAPSHOTS": "2",
	} {
		t.Setenv(k, v)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, nil) }()

	mq, err := natsx.Connect(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer mq.NC.Close()
	var tb *iceberg.Table
	eventually := func(what string, ok func() bool) {
		t.Helper()
		for limit := time.Now().Add(30 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(limit) {
				t.Fatal("timeout: " + what)
			}
		}
	}
	const changes = 20
	for i := range changes {
		m := &nats.Msg{Subject: "cdc.a.b", Header: nats.Header{jetstream.MsgIDHeader: {fmt.Sprint(i)}},
			Data: fmt.Appendf(nil, `{"op":"c","after":{"id":%d},"ts_ms":1760000000000,"source":{"schema":"a","table":"b","lsn":%d}}`, i, i)}
		if _, err := mq.JS.PublishMsg(ctx, m); err != nil {
			t.Fatal(err)
		}
		eventually("the commit", func() bool {
			if tb, err = catalog(url).Load(ctx, "bronze.a_b"); err != nil {
				return false
			}
			s := tb.Metadata().Current()
			return s != nil && s.Summary["total-records"] == fmt.Sprint(i+1)
		})
	}
	eventually("the maintenance", func() bool {
		if err := tb.Refresh(ctx); err != nil {
			t.Fatal(err)
		}
		files, err := tb.Files(ctx, tb.Metadata().Current())
		return err == nil && len(files) < 16 && len(tb.Metadata().Snapshots) == 2
	})
	if rows := tb.Metadata().Current().Summary["total-records"]; rows != fmt.Sprint(changes) {
		t.Errorf("%s rows, want %d", rows, changes)
	}
	stop()
	if err := <-done; err != nil {
		t.Error(err)
	}
}

// loopback is an address on which no other test listens.
func loopback() string { return fmt.Sprintf("127.%d.%d.1", 1+rand.IntN(250), rand.IntN(250)) }

// A pod that can never work ends with the reason, instead of being alive and
// not ready for ever.
func TestWrongEndpoint(t *testing.T) {
	t.Setenv("LISTEN_HOST", loopback())
	t.Setenv("S3_ENDPOINT", "object-store:8080")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := Run(ctx, nil); ctx.Err() != nil || err == nil || !strings.Contains(err.Error(), "S3_ENDPOINT") {
		t.Fatalf("%v, %v", err, ctx.Err())
	}
}
