// Package cdc publishes every change of the captured tables to the queue, in
// the order in which they happened to each row, and never misses one.
//
// # Order
//
// A trigger writes each change to cdc.change_log in the transaction that made
// it. Positions come from a sequence, and a sequence is not transactional: a
// transaction may take position 7, another take 8 and commit first. A reader
// that remembers "I am at 8" never sees 7.
//
//	T1  begin, takes 7 ............................ commit
//	T2           begin, takes 8, commit
//	reader                             reads 8          7 is lost
//
// Reading only below pg_snapshot_xmin (all those transactions are over) and
// still keeping a position does not fix it, because positions and transaction
// ids can be in opposite orders. Keeping a transaction id instead reads
// everything, but may deliver two changes of the same row swapped, when an
// unrelated transaction keeps xmin between them.
//
// So the reader follows positions and never jumps over a hole on faith. While
// there is no hole, every visible change is safe. At a hole it takes a
// barrier: the last position handed out and, after that, a new transaction id
// of its own. Whoever owns a position up to there already had a smaller id.
// Once pg_snapshot_xmin reaches the barrier all of them are over, and
// positions still missing were rolled back. (pg_snapshot_xmax cannot be the
// barrier: it is the last finished id plus one, and may be below a running one.)
//
// # Delivery
//
// The position of the last message in the stream is the progress that counts.
// Each publish says which stream sequence it expects to follow, so a reader
// that lost its lease without noticing is refused by the broker, and a crash
// between publishing and saving repeats nothing.
//
// Logical decoding would do the first part for free, but reading a pgoutput
// slot kills the session in PGlite 0.6.3. Source is the seam where a WAL
// reader fits on a regular Postgres. There is none in this repository: it
// would be a second implementation that the browser cannot exercise.
//
// # Environment
//
//	CDC_TABLES   comma separated schema.table, default all tables of the platform.
//	             Each needs a primary key
package cdc

import (
	"context"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/cdc/event"
)

// Record is a change with what the message needs besides its body.
type Record struct {
	event.Change
	Traceparent string
}

// Source reads committed changes in an order that never goes back.
type Source interface {
	// Read returns changes after a position, in order, and the position that is
	// safe to continue from. It does not wait for new ones. When there are
	// changes but none is safe yet, waiting is true.
	Read(ctx context.Context, after int64, limit int) (records []Record, next int64, waiting bool, err error)
	// Prepare makes the source ready, including rows that existed before the
	// capture. It is called often, does a bounded amount of work, and tells if
	// there is more to do.
	Prepare(ctx context.Context) (more bool, err error)
	// Restart makes Prepare copy the existing rows again. They, the deletes that
	// nobody has read and all later changes get positions after the one given.
	Restart(ctx context.Context, after int64) error
	// Knows tells if a change that is in the queue comes from this history. It
	// does not when the database went back in time: to a backup, or to a replica
	// that missed the last commits.
	Knows(ctx context.Context, c event.Change) (bool, error)
}

// patience is how long a statement may take. Without a limit, a connection
// that dies without a word stops the capture until TCP notices.
var patience = 30 * time.Second

// lag is how long ago a change was made.
func (r Record) lag(now time.Time) time.Duration { return now.Sub(time.UnixMilli(r.TsMS)) }
