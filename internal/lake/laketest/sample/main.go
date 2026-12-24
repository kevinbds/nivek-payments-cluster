//go:build !js

// Command sample serves an object store with one bronze table until its
// standard input closes. The tests of images/query read it.
//
// The table bronze.payments_payments gets one commit per file. Row i has
// id p<i>, amount i, status captured when i is even and declined when it is
// odd, a merchant m<i%7>, and a _ts that spreads the rows over the days. The
// column note appears in the last commit, equal to "late". The table
// bronze.payments_created has no version yet.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/laketest"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore"
)

func main() {
	rows := flag.Int64("rows", 1000, "rows of the table")
	files := flag.Int64("files", 4, "commits, one file each")
	days := flag.Int64("days", 2, "days that the rows cover")
	signed := flag.Bool("signed", false, "require signed requests")
	flag.Parse()
	dir, err := os.MkdirTemp("", "lake-sample-")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	if err := run(dir, *rows, *files, *days, *signed); err != nil {
		log.Print(err)
	}
}

func run(dir string, rows, files, days int64, signed bool) error {
	store, err := objectstore.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	if err := store.CreateBucket("lake"); err != nil {
		return err
	}
	h := objectstore.Handler{Store: store}
	if signed {
		h.Credentials = laketest.Credentials
	}
	var requests, bytes atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/-/stats" {
			_, _ = fmt.Fprintf(w, `{"requests":%d,"bytes":%d}`, requests.Load(), bytes.Load())
			return
		}
		requests.Add(1)
		h.ServeHTTP(&counter{w, &bytes}, r)
	}))
	defer srv.Close()

	ctx := context.Background()
	c := &iceberg.Catalog{S3: laketest.Client(srv.URL), Bucket: "lake"}
	t, err := c.Create(ctx, "bronze.payments_payments", []iceberg.Field{
		{Name: "_ts", Type: parquet.TimestampTZ}, {Name: "_op", Type: parquet.String}, {Name: "_lsn", Type: parquet.Long},
		{Name: "id", Type: parquet.String}, {Name: "merchant_id", Type: parquet.String}, {Name: "amount", Type: parquet.Long}, {Name: "status", Type: parquet.String},
	}, []iceberg.PartitionField{{SourceID: 0, Name: "_ts_day", Transform: iceberg.Day}}, nil)
	if err != nil {
		return err
	}
	if _, err := c.Create(ctx, "bronze.payments_created", []iceberg.Field{{Name: "id", Type: parquet.String}}, nil, nil); err != nil {
		return err
	}
	const firstDay, dayMicros = 20_000, int64(24 * time.Hour / time.Microsecond)
	for f := range files {
		late := f == files-1
		if late {
			if err := t.Commit(ctx, func(tx *iceberg.Tx) error {
				return tx.AddColumns([]iceberg.Field{{Name: "note", Type: parquet.String}})
			}); err != nil {
				return err
			}
		}
		day := firstDay + f*days/files
		w, err := t.NewFile(ctx, []any{day}, 0)
		if err != nil {
			return err
		}
		from, to := f*rows/files, (f+1)*rows/files
		for i := from; i < to; i++ {
			v := w.Values
			v[0].Int(day*dayMicros + i)
			v[1].Bytes([]byte("c"))
			v[2].Int(i + 1)
			v[3].Bytes(fmt.Appendf(nil, "p%d", i))
			v[4].Bytes(fmt.Appendf(nil, "m%d", i%7))
			v[5].Int(i)
			v[6].Bytes([]byte([]string{"captured", "declined"}[i%2]))
			if late {
				v[7].Bytes([]byte("late"))
			}
			if (i-from)%4096 == 4095 {
				if err := w.EndRows(4096); err != nil {
					return err
				}
			}
		}
		if err := w.EndRows(int((to - from) % 4096)); err != nil {
			return err
		}
		file, err := w.Finish()
		if err != nil {
			return err
		}
		if err := t.Commit(ctx, func(tx *iceberg.Tx) error { return tx.Append([]iceberg.DataFile{file}, nil) }); err != nil {
			return err
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"url": srv.URL}); err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
	return nil
}

type counter struct {
	http.ResponseWriter
	n *atomic.Int64
}

func (c *counter) Write(p []byte) (int, error) {
	n, err := c.ResponseWriter.Write(p)
	c.n.Add(int64(n))
	return n, err
}
