// Package objectstore is an S3 subset over an ordinary directory. It exists
// because the lake needs an object store and a browser tab has none; on Linux
// any S3 can take its place.
//
// Environment:
//
//	OBJECT_STORE_DIR       where the data lives, default /data
//	OBJECT_STORE_BUCKETS   comma separated, created at start, default lake
//	AWS_ACCESS_KEY_ID      with AWS_SECRET_ACCESS_KEY, requires signed requests;
//	                       one without the other is an error
package objectstore

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
)

func init() { service.Register("object-store", run) }

func run(ctx context.Context, _ []string) error {
	cred := s3.Credentials{AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"), SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY")}
	if cred.AccessKey == "" && cred.SecretKey != "" {
		return errors.New("AWS_SECRET_ACCESS_KEY is set and AWS_ACCESS_KEY_ID is not")
	}
	if cred.SecretKey == "" && cred.AccessKey != "" {
		return errors.New("AWS_ACCESS_KEY_ID is set and AWS_SECRET_ACCESS_KEY is not")
	}
	store, err := Open(platform.Env("OBJECT_STORE_DIR", "/data"))
	if err != nil {
		return err
	}
	for name := range strings.SplitSeq(platform.Env("OBJECT_STORE_BUCKETS", "lake"), ",") {
		if err := store.CreateBucket(strings.TrimSpace(name)); err != nil {
			return errors.Join(err, store.Close())
		}
	}
	return errors.Join(serveUntilBroken(ctx, Handler{Store: store, Credentials: cred}), store.Close())
}

// serveUntilBroken also ends when the journal fails. From then on every write
// would get an error, and only a new process, which rereads the journal, helps.
func serveUntilBroken(ctx context.Context, h Handler) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	served := make(chan error, 1)
	go func() { served <- service.ServeHTTP(ctx, platform.PortHTTP, h, nil) }()
	select {
	case err := <-served:
		return err
	case err := <-h.Store.journal.failed:
		stop()
		return errors.Join(err, <-served)
	}
}
