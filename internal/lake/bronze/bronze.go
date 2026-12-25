// Package bronze writes raw data to the lake as it arrives: the changes of
// the database, in micro-batches from the queue, and large files, over HTTP.
//
// # Position
//
// One writer reads the queue in order, without acknowledgements. Each commit
// stores in the snapshot, next to the rows, the last message of the batch: its
// sequence and its id. When all tables of the batch are committed the writer
// purges the stream up to that message, and keeps the message itself.
//
// So a writer that starts reads from the first message in the stream, which is
// the oldest one that may be missing from the lake, and skips in each table
// what is already there. The position of a table counts only if the stream
// still has the message it names. A sequence alone says nothing: a stream that
// was created again, or lost its end in a crash, gives the same numbers to
// other messages. When it does not count nothing is skipped, and the table may
// get a change twice, which the next layer expects.
//
// Two writers may overlap for a moment, during a rollout. The commit is a
// conditional PUT on the pointer of the table, and it requires the position
// that the writer started from. The one that loses drops its batch and starts
// again.
//
// # Schema
//
// A new column enters the table with its first value that is not null. The
// type of a column never changes: a value that does not fit goes, by name, to
// the _rescued column of its row, and so does a number with more digits than a
// double can hold. A message that is not a change at all goes
// to the dead letters, and a bad row of a file to the quarantine table.
package bronze

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/cdc/event"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/lake/bronze"

// Every bronze table is partitioned by the day of _ts. Queries filter on _ts
// and never mention the partition.
var (
	byDay      = []iceberg.PartitionField{{SourceID: 0, Name: "_ts_day", Transform: iceberg.Day}}
	changeCols = []iceberg.Field{
		{Name: "_ts", Type: parquet.TimestampTZ, Doc: "when the change was made"},
		{Name: "_op", Type: parquet.String, Doc: "c, u, d, or r for rows older than the capture"},
		{Name: "_lsn", Type: parquet.Long, Doc: "orders the changes of a row"},
		{Name: "_txid", Type: parquet.Long, Doc: "transaction in the database"},
		{Name: "_seq", Type: parquet.Long, Doc: "sequence in the queue"},
		{Name: "_rescued", Type: parquet.String, Doc: "JSON with the values that do not fit their columns"},
	}
)

// Keys of the snapshot summary with the position of a table.
const (
	summarySequence = "cluster.nats.sequence"
	summaryMessage  = "cluster.nats.message"
)

// position names a message of the stream.
type position struct {
	seq uint64
	id  string
}

func positionOf(s *iceberg.Snapshot) (p position) {
	if s != nil {
		p.seq, _ = strconv.ParseUint(s.Summary[summarySequence], 10, 64)
		p.id = s.Summary[summaryMessage]
	}
	return p
}

// message is a change on its way to a table.
type message struct {
	event.Change
	seq  uint64
	from trace.SpanContext // of whoever made the change
}

// decode chooses the table of a message. An error means that it will never
// be a change, however often it is read.
func decode(subject string, data []byte) (table string, m message, err error) {
	if err := json.Unmarshal(data, &m.Change); err != nil {
		return "", m, err
	}
	if err := object(m.row(), func(string, jsontext.Value) error { return nil }); err != nil {
		return "", m, fmt.Errorf("row of the change: %w", err)
	}
	name := strings.TrimPrefix(subject, "cdc.")
	table = m.Source.Schema + "_" + m.Source.Table
	if name != m.Source.Schema+"."+m.Source.Table || !validName(table) {
		return "", m, errors.New("the subject does not name the table of the change")
	}
	return "bronze." + table, m, nil
}

func (m message) row() json.RawMessage {
	if m.Op == "d" {
		return m.Before
	}
	return m.After
}

func validName(s string) bool {
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
			return false
		}
	}
	return s != "" && len(s) <= 100
}

// errMoved means that another writer committed to the table.
var errMoved = errors.New("the table has another position than expected")

// appendChanges commits rows of one table and moves its position from old to next.
func appendChanges(ctx context.Context, t *iceberg.Table, rows []message, old, next position) error {
	for {
		err := tryAppend(ctx, t, rows, old, next)
		if !errors.Is(err, iceberg.ErrColumnType) {
			return err
		}
		// Someone added a column with another type than the one we chose. Now
		// it is the type of the table, and the values are read again with it.
		if err := t.Refresh(ctx); err != nil {
			return err
		}
	}
}

func tryAppend(ctx context.Context, t *iceberg.Table, rows []message, old, next position) error {
	b := newBlock(t.Metadata().Schema(), nil)
	days := map[int64][]int{}
	for i, m := range rows {
		b.addChange(m)
		b.end()
		day := iceberg.DayOf(m.TsMS * 1000)
		days[day] = append(days[day], i)
	}
	if err := evolve(ctx, t, b); err != nil {
		return err
	}
	var files []iceberg.DataFile
	for day, index := range days {
		f, err := t.NewFile(ctx, []any{day}, 0)
		if err != nil {
			return err
		}
		for from := 0; from < len(index); {
			to := from + 1
			for to < len(index) && index[to] == index[to-1]+1 {
				to++
			}
			if err := b.appendTo(f, index[from], index[to-1]+1); err != nil {
				f.Abort()
				return err
			}
			from = to
		}
		file, err := f.Finish()
		if err != nil {
			return err
		}
		files = append(files, file)
	}
	return t.Commit(ctx, func(tx *iceberg.Tx) error {
		if positionOf(tx.Base()) != old {
			// The files stay behind for RemoveOrphans. Deleting them here would
			// be wrong after a lost answer, when they are in the table.
			return errMoved
		}
		return tx.Append(files, map[string]string{summarySequence: strconv.FormatUint(next.seq, 10), summaryMessage: next.id})
	}, trace.WithLinks(links(rows)...))
}

// maxLinks is the default limit of OpenTelemetry for one span.
const maxLinks = 128

// links leads from a commit to the traces of the requests it stores.
func links(rows []message) (out []trace.Link) {
	seen := map[trace.TraceID]bool{}
	for _, m := range rows {
		if id := m.from.TraceID(); m.from.IsSampled() && !seen[id] && len(out) < maxLinks {
			seen[id] = true
			out = append(out, trace.Link{SpanContext: m.from})
		}
	}
	return out
}

// evolve adds the columns of a block that the table does not have. It is a
// commit of its own, because files need the ids that it assigns.
func evolve(ctx context.Context, t *iceberg.Table, b *block) error {
	if len(b.missing(t.Metadata().Schema())) == 0 {
		return nil
	}
	return t.Commit(ctx, func(tx *iceberg.Tx) error {
		fields := b.missing(tx.Meta.Schema())
		// Someone may have added a column with the same name meanwhile.
		for _, c := range b.cols {
			if f, ok := tx.Meta.Schema().Lookup(c.name); ok && f.Type != c.values.Type {
				return fmt.Errorf("column %s: %w", c.name, iceberg.ErrColumnType)
			}
		}
		if len(fields) == 0 {
			return iceberg.ErrNothing
		}
		return tx.AddColumns(fields)
	})
}

func (b *block) addChange(m message) {
	b.moment("_ts", time.UnixMilli(m.TsMS))
	b.text("_op", []byte(m.Op))
	b.long("_lsn", m.Source.LSN)
	if id, err := strconv.ParseInt(m.Source.TxID, 10, 64); err == nil {
		b.long("_txid", id)
	}
	b.long("_seq", int64(m.seq))
	b.hints = make(map[string]parquet.Type, len(m.Source.Fractional))
	for _, name := range m.Source.Fractional {
		b.hints[name] = parquet.Double
	}
	rescued := map[string]json.RawMessage{}
	_ = object(m.row(), func(name string, v jsontext.Value) error { // decode checked the syntax
		if strings.HasPrefix(name, "_") {
			rescued[name] = json.RawMessage(v.Clone()) // would clash with our own columns
		} else if err := b.json(name, v); err != nil {
			rescued[name] = json.RawMessage(v.Clone())
		}
		return nil
	})
	if len(rescued) > 0 {
		text, _ := json.Marshal(rescued)
		b.text("_rescued", text)
	}
}
