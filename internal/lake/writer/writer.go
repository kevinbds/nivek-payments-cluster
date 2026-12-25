// Package writer is the lake-writer service: it moves the changes of the
// database from the queue into the bronze tables, builds the silver and gold
// tables from them, and keeps all of them small.
//
// Environment:
//
//	LAKE_BUCKET       default lake
//	LAKE_BATCH_ROWS   the most messages of a commit, default 2000
//	LAKE_BATCH_WAIT   how long a change waits for others, default 1s
//	LAKE_BATCH_MAX_WAIT   the same while the stream stays busy, default 5s
//	LAKE_MODELS_EVERY   how often silver and gold follow bronze, default 10s
//	LAKE_MAINTENANCE_EVERY   how often small files are merged and old ones deleted, default 1m
//	LAKE_SNAPSHOT_AGE   how long a version stays readable after the next one, default 10m
//	LAKE_SNAPSHOTS    how many versions stay however old they are, default 100
//	QUERY_URL         the pod that computes them, default http://query:8080
//	S3_ENDPOINT, AWS_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
//
// Routes: GET /v1/status, and those of internal/lake/models.
package writer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/bronze"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/models"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
	"github.com/kevinbds/nivek-payments-cluster/lake"
)

func init() { service.Register("lake-writer", Run) }

// Status is the answer of GET /v1/status.
type Status struct {
	CommittedRows int64  `json:"committed_rows"` // since the pod started
	Position      uint64 `json:"position"`       // last sequence of the queue that is in the lake
}

// Run blocks until ctx ends.
func Run(ctx context.Context, _ []string) error {
	rows, err := platform.EnvInt("LAKE_BATCH_ROWS", 2000, 1, math.MaxInt)
	if err != nil {
		return err
	}
	wait, err := platform.EnvDuration("LAKE_BATCH_WAIT", time.Second, time.Millisecond)
	if err != nil {
		return err
	}
	maxWait, err := platform.EnvDuration("LAKE_BATCH_MAX_WAIT", 5*time.Second, time.Millisecond)
	if err != nil {
		return err
	}
	every, err := platform.EnvDuration("LAKE_MODELS_EVERY", 10*time.Second, time.Millisecond)
	if err != nil {
		return err
	}
	tend, err := platform.EnvDuration("LAKE_MAINTENANCE_EVERY", time.Minute, time.Millisecond)
	if err != nil {
		return err
	}
	maxAge, err := platform.EnvDuration("LAKE_SNAPSHOT_AGE", 10*time.Minute, time.Millisecond)
	if err != nil {
		return err
	}
	keep, err := platform.EnvInt("LAKE_SNAPSHOTS", 100, 1, math.MaxInt)
	if err != nil {
		return err
	}
	list, err := models.Load(lake.Models)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	catalog := &iceberg.Catalog{S3: s3.FromEnv(), Bucket: platform.Env("LAKE_BUCKET", "lake")}
	stream := &bronze.Stream{Catalog: catalog, Rows: rows, Bytes: 8 << 20, Wait: wait, MaxWait: maxWait}

	// Handles of its own: a model must see what is published, not what a batch
	// in progress knows.
	runner := &models.Runner{Catalog: catalog, Models: list, Cut: stream.Between,
		Query: &models.Query{URL: platform.Env("QUERY_URL", "http://query:8080"), HTTP: service.HTTPClient(3 * time.Minute)}}

	mux := http.NewServeMux()
	runner.Register(mux)
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Status{stream.Committed.Load(), stream.Position.Load()})
	})
	connected, ended := make(chan struct{}), make(chan error, 1)
	go func() {
		// The port opens before this, so the probes see a pod that waits.
		if err := catalog.S3.Wait(ctx); err != nil {
			ended <- err
			stop()
			return
		}
		mq, err := natsx.Connect(ctx, "lake-writer")
		if err != nil {
			ended <- fmt.Errorf("queue: %w", err)
			stop()
			return
		}
		defer mq.Close()
		stream.MQ = mq
		close(connected)
		stream.Run(ctx)
		ended <- nil
	}()
	var background sync.WaitGroup
	for _, loop := range []func(){
		func() { runner.Loop(ctx, every) },
		func() { newMaintenance(catalog, stream.Between, maxAge, keep).loop(ctx, tend) },
	} {
		background.Go(func() {
			select {
			case <-connected:
				loop()
			case <-ctx.Done():
			}
		})
	}
	err = service.ServeHTTP(ctx, platform.PortHTTP, mux, func(ctx context.Context) error {
		select {
		case <-connected:
			return nil
		default:
			return errors.New("waiting for the object store or the queue")
		}
	})
	stop()
	background.Wait()
	if e := <-ended; e != nil && !errors.Is(e, context.Canceled) {
		err = errors.Join(err, e)
	}
	return err
}
