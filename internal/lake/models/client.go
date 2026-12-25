package models

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

// Query is a client of the query pod. docs/contracts.md describes its API.
type Query struct {
	URL  string
	HTTP *http.Client
}

// ErrAsleep means that no query pod answers. It sleeps while nobody looks at
// the lake, so this is not a failure.
var ErrAsleep = errors.New("the query pod is not running")

// refused is an answer that stays the same while the tables do.
type refused struct{ error }

var probe = platform.HTTPClient(5 * time.Second)

// awake asks before there is work. The question leaves no trace, or a pod that
// sleeps would look like one that fails, every few seconds.
func (q *Query) awake(ctx context.Context) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, q.URL+"/readyz", nil)
	if err != nil {
		return false
	}
	res, err := probe.Do(req)
	if err != nil {
		return false
	}
	_ = res.Body.Close()
	return res.StatusCode == http.StatusOK
}

// source is how a statement sees a table: as it is at a snapshot, or as some of
// its files. Columns are there with their types even if the table lacks them.
type source struct {
	Snapshot int64             `json:"snapshot,omitempty,string"`
	Files    []file            `json:"files,omitzero"`
	Columns  map[string]string `json:"columns,omitempty"`
}

type file struct {
	Path      string  `json:"path"`
	Bytes     int64   `json:"bytes"`
	Rows      int64   `json:"rows,omitempty"`
	Partition *string `json:"partition,omitempty"`
}

func (q *Query) post(ctx context.Context, path string, body, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, q.URL+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := q.HTTP.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if broken, ok := errors.AsType[*net.OpError](err); ok && broken.Op == "dial" {
			return fmt.Errorf("%w: %w", ErrAsleep, err)
		}
		return fmt.Errorf("query: the pod did not finish the request: %w", err)
	}
	defer res.Body.Close()
	if b, err = io.ReadAll(io.LimitReader(res.Body, 64<<20)); err != nil {
		return fmt.Errorf("query: %w", err)
	}
	if res.StatusCode != http.StatusOK {
		var failure struct {
			Error struct{ Code, Message string }
		}
		if json.Unmarshal(b, &failure) != nil || failure.Error.Code == "" {
			return fmt.Errorf("query: status %d", res.StatusCode)
		}
		if failure.Error.Code == "starting" {
			return ErrAsleep
		}
		err := fmt.Errorf("query: %s: %s", failure.Error.Code, failure.Error.Message)
		if res.StatusCode == http.StatusBadRequest || res.StatusCode == http.StatusRequestEntityTooLarge {
			return refused{err} // a wrong statement, or too much data for it
		}
		return err
	}
	return json.Unmarshal(b, out)
}

type request struct {
	SQL       string            `json:"sql"`
	Sources   map[string]source `json:"sources"`
	TimeoutMS int               `json:"timeout_ms"`

	MaxRows     int            `json:"max_rows,omitempty"`
	Folder      string         `json:"folder,omitempty"`
	FieldIDs    map[string]int `json:"field_ids,omitempty"`
	PartitionBy string         `json:"partition_by,omitempty"`
}

const timeoutMS = 120_000

// rows runs a statement with a small result.
func (q *Query) rows(ctx context.Context, sql string, sources map[string]source) ([][]any, error) {
	var out struct {
		Rows      [][]any
		Truncated bool
	}
	err := q.post(ctx, "/v1/query", request{SQL: sql, Sources: sources, TimeoutMS: timeoutMS, MaxRows: 100_000}, &out)
	if err == nil && out.Truncated {
		err = errors.New("query: the result was cut")
	}
	return out.Rows, err
}

// build writes the rows of a statement into the folder of a table.
func (q *Query) build(ctx context.Context, sql string, sources map[string]source, folder string, schema iceberg.Schema, partition string) ([]file, error) {
	ids := map[string]int{}
	for _, f := range schema.Fields {
		ids[f.Name] = f.ID
	}
	var out struct{ Files []file }
	err := q.post(ctx, "/v1/build", request{SQL: sql, Sources: sources, TimeoutMS: timeoutMS, Folder: folder, FieldIDs: ids, PartitionBy: partition}, &out)
	return out.Files, err
}

// Lineage says which columns of its sources a model depends on.
type Lineage struct {
	Columns map[string][]string `json:"columns"` // by column of the model, with the filters and keys that choose the row
	Rows    []string            `json:"rows"`    // what decides which rows there are
}

func (q *Query) lineage(ctx context.Context, sql string, sources map[string]source) (l Lineage, err error) {
	err = q.post(ctx, "/v1/lineage", request{SQL: sql, Sources: sources, TimeoutMS: timeoutMS}, &l)
	return l, err
}

// describe returns the columns of a statement.
func (q *Query) describe(ctx context.Context, sql string, sources map[string]source) ([]Column, error) {
	rows, err := q.rows(ctx, "select column_name, column_type from (describe "+sql+"\n)", sources)
	columns := make([]Column, len(rows))
	for i, r := range rows {
		columns[i] = Column{Name: fmt.Sprint(r[0]), Type: fmt.Sprint(r[1])}
	}
	return columns, err
}

var stored = map[string]parquet.Type{
	"BOOLEAN": parquet.Boolean, "INTEGER": parquet.Int, "BIGINT": parquet.Long, "FLOAT": parquet.Float, "DOUBLE": parquet.Double, "DATE": parquet.Date,
	"TIMESTAMP": parquet.Timestamp, "TIMESTAMP WITH TIME ZONE": parquet.TimestampTZ, "VARCHAR": parquet.String,
}

func fieldsOf(columns []Column) ([]iceberg.Field, error) {
	fields := make([]iceberg.Field, len(columns))
	for i, c := range columns {
		t, ok := stored[c.Type]
		if !ok {
			return nil, fmt.Errorf("column %s is %s, which the tables do not store: cast it", c.Name, c.Type)
		}
		fields[i] = iceberg.Field{Name: c.Name, Type: t, Doc: c.Doc}
	}
	return fields, nil
}
