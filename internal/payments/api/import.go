package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	importBatch     = 500    // rows per transaction
	importMaxErrors = 10_000 // rows whose error is stored; after that they are only counted
)

// progress is an import as the API shows it.
type progress struct {
	ID         string     `json:"id"`
	Format     string     `json:"format"`
	Status     string     `json:"status"` // running, done or interrupted
	Bytes      int64      `json:"bytes"`
	Rows       int64      `json:"rows"`
	Accepted   int64      `json:"accepted"`
	Duplicates int64      `json:"duplicates"`
	Rejected   int64      `json:"rejected"`
	Detail     string     `json:"detail,omitempty"`
	StartedAt  time.Time  `json:"started_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
	Errors     []rowError `json:"errors,omitempty"` // the first ones; the rest is in /errors
}

type rowError struct {
	Line   int64  `json:"line"`
	Detail string `json:"detail"`
}

// importPayments reads a file of any size, one line at a time, and answers
// when it ends. Meanwhile GET /v1/imports/{id} shows the progress.
//
// Memory stays at one batch because nothing is read before the previous batch
// is stored, and the client feels it through the connection. The outbox is
// bounded the same way: when the rest of the system falls behind, the import
// stops reading.
//
// The Idempotency-Key names the import, and each row gets a key from it and
// from its line, unless the file has its own. After any failure, sending the
// same file with the same key continues where it stopped.
//
// The import belongs to one request at a time, by a lease that the request
// renews while it lives. A client that sends nothing for a while loses it, or
// a connection that nobody closed would keep the import forever.
func (s *Server) importPayments(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.Header.Get("Idempotency-Key")
	if !idPattern.MatchString(id) {
		fail(w, r, http.StatusBadRequest, "idempotency-key", "Send an Idempotency-Key header with 1 to 64 letters, digits, dots, dashes or underscores. It names the import.")
		return
	}
	in := newLines(&upload{r.Body, http.NewResponseController(w), s.silence})
	format, parse := "jsonl", parser(parseJSON)
	switch kind, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); kind {
	case "application/x-ndjson", "application/jsonl", "application/x-jsonlines":
	case "text/csv":
		format = "csv"
		header, err := in.next()
		if err == nil {
			parse, err = csvParser(header)
		}
		if errors.Is(err, errSilent) {
			stalled(w, r)
			return
		}
		if err != nil {
			fail(w, r, http.StatusBadRequest, "csv-header", err.Error())
			return
		}
	default:
		fail(w, r, http.StatusUnsupportedMediaType, "wrong-content-type", "Send text/csv or application/x-ndjson.")
		return
	}

	run := &importRun{Server: s, progress: progress{ID: id, Format: format}, in: in, parse: parse}
	ok, err := run.begin(ctx)
	if err != nil {
		broken(w, r, err)
		return
	}
	if !ok {
		fail(w, r, http.StatusConflict, "import-running", "This import is being read right now.")
		return
	}
	reading, stop := context.WithCancel(ctx)
	var renewing sync.WaitGroup
	renewing.Go(func() { run.renew(reading) })
	err = run.read(ctx)
	stop()
	renewing.Wait()
	run.Status = "done"
	if err != nil {
		run.Status, run.Detail = "interrupted", howToContinue
		slog.WarnContext(ctx, "import interrupted", "import", id, "rows", run.Rows, "err", err)
	}
	// The client may be gone, and the status still has to be written.
	end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if saveErr := run.save(end); err == nil {
		err = saveErr
	}
	switch {
	case err == nil:
		s.answerImport(w, r, id)
	case errors.Is(err, errSilent):
		stalled(w, r)
	case errors.Is(err, errTaken):
		fail(w, r, http.StatusConflict, "import-running", "This import is being read right now.")
	default:
		broken(w, r, err)
	}
}

const howToContinue = "Send the same file with the same Idempotency-Key to continue."

func stalled(w http.ResponseWriter, r *http.Request) {
	fail(w, r, http.StatusRequestTimeout, "upload-stalled", "The file stopped arriving. "+howToContinue)
}

// upload is the body of an import. A read that waits for too long ends it.
type upload struct {
	io.Reader
	conn    *http.ResponseController
	silence time.Duration
}

var errSilent = errors.New("the client sent nothing for too long")

func (u *upload) Read(b []byte) (int, error) {
	_ = u.conn.SetReadDeadline(time.Now().Add(u.silence))
	n, err := u.Reader.Read(b)
	switch {
	case err == io.EOF:
		// net/http reads on, to notice when the client leaves. A deadline that
		// ends there would look like that.
		_ = u.conn.SetReadDeadline(time.Time{})
	case errors.Is(err, os.ErrDeadlineExceeded):
		err = errSilent
	}
	return n, err
}

type importRun struct {
	*Server
	progress
	in     *lines
	parse  parser
	orders []order
	at     []int64 // line of each order
	errs   []rowError
	stored int
}

// begin takes the import, unless another request is reading it. Counters
// start again, because rows stored before are counted as duplicates. The time
// it started tells this request from any other that takes the import later.
func (run *importRun) begin(ctx context.Context) (bool, error) {
	err := run.pool.QueryRow(ctx, `insert into payments.imports (id, format, status, locked_until) values ($1, $2, 'running', now() + $3 * interval '1 millisecond')
		on conflict (id) do update set format = excluded.format, status = 'running', locked_until = excluded.locked_until, detail = null,
			bytes = 0, rows = 0, accepted = 0, duplicates = 0, rejected = 0, started_at = now(), updated_at = now()
		where imports.status <> 'running' or imports.locked_until < now()
		returning started_at`, run.ID, run.Format, run.lease.Milliseconds()).Scan(&run.StartedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, err = run.pool.Exec(ctx, "delete from payments.import_errors where import_id = $1", run.ID)
	return true, err
}

// renew keeps the import while its rows arrive slowly. When it fails, or the
// import has a new owner, the next save finds out.
func (run *importRun) renew(ctx context.Context) {
	tick := time.NewTicker(run.lease / 3)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			_, _ = run.pool.Exec(ctx, "update payments.imports set locked_until = now() + $3 * interval '1 millisecond' where id = $1 and started_at = $2",
				run.ID, run.StartedAt, run.lease.Milliseconds())
		}
	}
}

func (run *importRun) read(ctx context.Context) error {
	for {
		line, err := run.in.next()
		run.Bytes = run.in.bytes
		switch {
		case errors.Is(err, io.EOF):
			return run.flush(ctx)
		case errors.Is(err, errLongLine):
			run.Rows++
			run.refuse(run.in.n, err.Error())
		case err != nil:
			return err // rows not stored yet come again with the retry
		case len(line) > 0:
			run.Rows++
			o, errs := run.parse(line)
			if errs != nil {
				run.refuse(run.in.n, describe(errs))
				break
			}
			if o.key == "" {
				o.key = run.ID + ":" + strconv.FormatInt(run.in.n, 10)
			}
			run.orders, run.at = append(run.orders, o), append(run.at, run.in.n)
		}
		if len(run.orders) == importBatch || len(run.errs) == importBatch {
			if err := run.flush(ctx); err != nil {
				return err
			}
		}
	}
}

func (run *importRun) refuse(line int64, detail string) {
	run.Rejected++
	run.errs = append(run.errs, rowError{line, detail})
}

// flush stores the rows read so far and their errors.
func (run *importRun) flush(ctx context.Context) (err error) {
	if len(run.orders) > 0 {
		if err := run.waitForOutbox(ctx); err != nil {
			return err
		}
		if err := run.store(ctx); err != nil {
			return err
		}
		run.orders, run.at = run.orders[:0], run.at[:0]
	}
	if n := min(len(run.errs), importMaxErrors-run.stored); n > 0 {
		at, details := make([]int64, n), make([]string, n)
		for i, e := range run.errs[:n] {
			at[i], details[i] = e.Line, e.Detail
		}
		if _, err := run.pool.Exec(ctx, `insert into payments.import_errors (import_id, line, detail)
			select $1, * from unnest($2::bigint[], $3::text[]) on conflict do nothing`, run.ID, at, details); err != nil {
			return err
		}
		run.stored += n
	}
	run.errs = run.errs[:0]
	run.Status = "running"
	return run.save(ctx)
}

func (run *importRun) store(ctx context.Context) (err error) {
	// Each batch is a trace of its own, linked to the request, and only its
	// first payment is traced to the end. One trace with a million payments
	// would be useless, and would cost more than the import.
	request := trace.LinkFromContext(ctx)
	ctx, end := payments.Span(trace.ContextWithSpanContext(ctx, trace.SpanContext{}), "payments.import.batch",
		attribute.String("import.id", run.ID), attribute.Int("import.rows", len(run.orders)))
	defer func() { end(err) }()
	trace.SpanFromContext(ctx).AddLink(request)
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		silent := "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-00"
		for i := range run.orders[1:] {
			run.orders[1+i].traceparent = silent
		}
	}
	done, err := run.create(ctx, run.orders)
	if err != nil {
		return err
	}
	for i, d := range done {
		switch {
		case d.conflict:
			run.refuse(run.at[i], "the idempotency key already belongs to a payment with other data")
		case d.replayed:
			run.Duplicates++
		default:
			run.Accepted++
		}
	}
	return nil
}

// waitForOutbox stops the import while too many events wait to be published.
// It gives up when none leaves for a while. Go only notices that a client is
// gone by reading, and here nothing is read, so without the limit an import
// abandoned during an outage would stay forever.
func (run *importRun) waitForOutbox(ctx context.Context) error {
	last, moved := int64(math.MaxInt64), time.Now()
	for wait := 20 * time.Millisecond; ; wait = min(wait*2, time.Second) {
		var pending int64
		if err := run.pool.QueryRow(ctx, "select count(*) from payments.outbox where waiting").Scan(&pending); err != nil {
			return err
		}
		if pending < run.maxPending {
			return nil
		}
		if pending < last {
			last, moved = pending, time.Now()
		} else if time.Since(moved) > run.patience {
			return fmt.Errorf("%d events are waiting and none was published in %s", pending, run.patience)
		}
		if wait == time.Second { // tell whoever is watching that the import is alive
			if err := run.save(ctx); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

var errTaken = errors.New("another request reads this import now")

// save writes the progress, as long as the import still belongs to this run.
func (run *importRun) save(ctx context.Context) error {
	tag, err := run.pool.Exec(ctx, `update payments.imports set status = $2, bytes = $3, rows = $4, accepted = $5, duplicates = $6, rejected = $7,
		detail = nullif($8, ''), updated_at = now(), locked_until = now() + $9 * interval '1 millisecond' where id = $1 and started_at = $10`,
		run.ID, run.Status, run.Bytes, run.Rows, run.Accepted, run.Duplicates, run.Rejected, run.Detail, run.lease.Milliseconds(), run.StartedAt)
	if err == nil && tag.RowsAffected() == 0 {
		err = errTaken
	}
	return err
}

func (s *Server) getImport(w http.ResponseWriter, r *http.Request) {
	s.answerImport(w, r, r.PathValue("id"))
}

func (s *Server) answerImport(w http.ResponseWriter, r *http.Request, id string) {
	rows, err := s.pool.Query(r.Context(), `select id, format, case when status = 'running' and locked_until < now() then 'interrupted' else status end,
		bytes, rows, accepted, duplicates, rejected, coalesce(detail, ''), started_at, updated_at from payments.imports where id = $1`, id)
	if err != nil {
		broken(w, r, err)
		return
	}
	p, err := pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (p progress, err error) {
		err = row.Scan(&p.ID, &p.Format, &p.Status, &p.Bytes, &p.Rows, &p.Accepted, &p.Duplicates, &p.Rejected, &p.Detail, &p.StartedAt, &p.UpdatedAt)
		p.StartedAt, p.UpdatedAt = p.StartedAt.UTC(), p.UpdatedAt.UTC()
		return p, err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		fail(w, r, http.StatusNotFound, "not-found", "There is no import with this id.")
		return
	}
	if err == nil && p.Rejected > 0 {
		p.Errors, err = s.importErrors(r.Context(), id, 0, 20)
	}
	if err != nil {
		broken(w, r, err)
		return
	}
	answer(w, http.StatusOK, p)
}

func (s *Server) importErrors(ctx context.Context, id string, after int64, limit int) ([]rowError, error) {
	rows, err := s.pool.Query(ctx, "select line, detail from payments.import_errors where import_id = $1 and line > $2 order by line limit $3", id, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[rowError])
}

func (s *Server) listImportErrors(w http.ResponseWriter, r *http.Request) {
	q, ok := readPage(w, r)
	if !ok {
		return
	}
	var after int64
	if q.cursor != "" {
		var err error
		if after, err = strconv.ParseInt(q.cursor, 10, 64); err != nil {
			fail(w, r, http.StatusBadRequest, "bad-query", "The cursor is not valid.")
			return
		}
	}
	errs, err := s.importErrors(r.Context(), r.PathValue("id"), after, q.limit+1)
	if err != nil {
		broken(w, r, err)
		return
	}
	if len(errs) == 0 && q.cursor == "" {
		// No errors, or no import.
		var exists bool
		if err := s.pool.QueryRow(r.Context(), "select exists (select from payments.imports where id = $1)", r.PathValue("id")).Scan(&exists); err != nil {
			broken(w, r, err)
			return
		}
		if !exists {
			fail(w, r, http.StatusNotFound, "not-found", "There is no import with this id.")
			return
		}
	}
	errs, more := cut(errs, q.limit)
	next := ""
	if more {
		next = strconv.FormatInt(errs[len(errs)-1].Line, 10)
	}
	answer(w, http.StatusOK, map[string]any{"errors": errs, "next_cursor": next})
}
