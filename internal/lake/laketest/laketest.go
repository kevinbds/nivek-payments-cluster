//go:build !js

// Package laketest starts a real object store for tests and asks PyIceberg,
// an independent implementation, to read what we wrote.
package laketest

import (
	"bufio"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore"
	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
)

// Credentials that the test store accepts.
var Credentials = s3.Credentials{AccessKey: "test", SecretKey: "secret", Region: "us-east-1"}

// Store serves an empty bucket called lake. wrap may add faults.
func Store(t testing.TB, wrap func(http.Handler) http.Handler) string {
	t.Helper()
	store, err := objectstore.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateBucket("lake"); err != nil {
		t.Fatal(err)
	}
	var h http.Handler = objectstore.Handler{Store: store, Credentials: Credentials}
	if wrap != nil {
		h = wrap(h)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(func() { srv.Close(); _ = store.Close() })
	return srv.URL
}

// Client for a store. Each call has connections of its own, as a pod would.
func Client(url string) *s3.Client {
	return &s3.Client{Endpoint: url, Credentials: Credentials, HTTP: &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 8}}}
}

// Python runs a script that prints JSON. The function table(name) opens a
// table through PyIceberg, and out(value) prints. The test is skipped unless
// LAKE_PYTHON names an interpreter with pyiceberg and pyarrow.
func Python(t testing.TB, url, script string, into any) {
	t.Helper()
	python := os.Getenv("LAKE_PYTHON")
	if python == "" {
		t.Skip("LAKE_PYTHON is not set")
	}
	const head = `
import sys, json
import pyarrow as pa, pyarrow.compute as pc
from pyiceberg.table import StaticTable
def table(name):
    return StaticTable.from_metadata('s3://lake/' + name.replace('.', '/'), {'s3.endpoint': sys.argv[1], 's3.access-key-id': 'test', 's3.secret-access-key': 'secret', 's3.region': 'us-east-1'})
def out(v): print(json.dumps(v, default=str))
`
	b, err := exec.Command(python, "-I", "-c", head+script, url).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			t.Fatalf("%v\n%s", err, exit.Stderr)
		}
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, into); err != nil {
		t.Fatalf("%v\n%s", err, b)
	}
}

// Query starts the query pod as Linux runs it, over a store, and returns its
// URL. The test is skipped without Node or the npm packages.
func Query(t testing.TB, store string) string {
	t.Helper()
	_, self, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(self), "../../..")
	engine := filepath.Join(root, "node_modules/@duckdb/duckdb-wasm/dist/duckdb-eh.wasm")
	node, err := exec.LookPath("node")
	if _, missing := os.Stat(engine); err != nil || missing != nil {
		t.Skip("the query pod needs Node and npm ci")
	}
	assets := t.TempDir()
	// The extensions are downloaded once and checked against their hashes.
	if out, err := exec.Command(node, filepath.Join(root, "images/query/build.ts"), assets).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if err := os.Symlink(engine, filepath.Join(assets, "duckdb.wasm")); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(node, filepath.Join(root, "images/query/node.ts"), assets)
	cmd.Env = append(os.Environ(), "PORT=0", "S3_ENDPOINT="+store, "AWS_ACCESS_KEY_ID="+Credentials.AccessKey, "AWS_SECRET_ACCESS_KEY="+Credentials.SecretKey, "AWS_REGION="+Credentials.Region)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	url := ""
	lines := bufio.NewScanner(stderr)
	for lines.Scan() {
		if port, ok := strings.CutPrefix(lines.Text(), "listening on "); ok {
			url = "http://127.0.0.1:" + port
		}
		if lines.Text() == "ready" {
			go func() {
				for lines.Scan() { // or the pod would block when the pipe is full
				}
			}()
			return url
		}
	}
	t.Fatal("the query pod did not start")
	return ""
}
