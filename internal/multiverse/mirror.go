package multiverse

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/db"
)

// Mirror is a real Postgres that gets the same bytes as the double, in the same
// order. Both answers are compared, and the service gets the real one.
type Mirror interface {
	// Exchange sends messages of the protocol and returns all that Postgres answers.
	Exchange(raw []byte) []byte
}

// Prepare makes the tables in an empty database. Its clock becomes the one of
// the universe: now() and clock_timestamp() are found first in a schema that
// reads the time from two settings.
func Prepare(m Mirror) {
	command(m, `drop schema if exists payments, ledger, universe cascade`)
	command(m, `create schema universe`)
	command(m, `create function universe.now() returns timestamptz language sql stable as $$ select pg_catalog.current_setting('universe.began')::timestamptz $$`)
	command(m, `create function universe.clock_timestamp() returns timestamptz language sql volatile as $$ select pg_catalog.current_setting('universe.now')::timestamptz $$`)
	command(m, `set search_path = universe, pg_catalog, public; set timezone = 'UTC'; set client_min_messages = error`)
	files, err := db.Migrations.ReadDir("migrations")
	if err != nil {
		panic(err)
	}
	for _, f := range files {
		if f.Name() >= "01" { // change data capture has triggers that no service here reads
			break
		}
		sql, err := db.Migrations.ReadFile("migrations/" + f.Name())
		if err != nil {
			panic(err)
		}
		command(m, string(sql))
	}
}

// Version is the one that Postgres gives.
func Version(m Mirror) string { return command(m, "show server_version")[0][0] }

func empty(m Mirror) {
	command(m, `truncate payments.payments, payments.transitions, payments.idempotency_keys, payments.outbox,
		ledger.accounts, ledger.transfers, ledger.entries, ledger.outbox restart identity cascade`)
}

// command runs statements that must not fail.
func command(m Mirror, sql string) (rows [][]string) {
	ms, _ := split(m.Exchange(frame(nil, 'Q', append([]byte(sql), 0))))
	for _, f := range ms {
		switch f.kind {
		case 'E':
			panic(fmt.Sprintf("%s: %q", sql, f.body))
		case 'D':
			rows = append(rows, fields(f.body))
		}
	}
	return rows
}

// mirrored is the session of a conn in the real Postgres.
type mirrored struct {
	w    *world
	open bool // a transaction
}

func (s *mirrored) rollback() {
	if s != nil && s.open {
		command(s.w.Mirror, "rollback")
		s.open = false
	}
}

func setting(name string, t time.Time) string {
	return fmt.Sprintf("select set_config('universe.%s', '%s', false)", name, moment(t))
}

// check repeats a request, and fails when the answer is not the one of the double.
func (s *mirrored) check(r request, at time.Time, explicit bool, double []byte) ([]byte, error) {
	m := s.w.Mirror
	if !s.open {
		command(m, setting("began", at))
	}
	if r.simple == "" && !s.open && explicit {
		command(m, setting("now", time.Now())+"; begin")
		s.open = true
	} else if r.simple == "" { // not in a transaction that failed, which only takes its end
		command(m, setting("now", time.Now()))
	}
	real := m.Exchange(r.raw)
	if r.simple != "" {
		s.open = false
	}
	if r.unknown {
		return real, nil
	}
	s.w.compared++
	if a, b := readable(double), readable(real); a != b {
		return nil, fmt.Errorf("the double and Postgres disagree about %q\ndouble:\n%s\nPostgres:\n%s", r.act(nil).what, a, b)
	}
	return real, nil
}

// fields reads a DataRow.
func fields(b []byte) []string {
	r := &reader{b}
	out := make([]string, r.short())
	for i := range out {
		if n := int32(r.long()); n < 0 {
			out[i] = "NULL"
		} else {
			out[i] = r.take(int(n))
		}
	}
	return out
}

// readable is an answer without what may differ: the order of the rows, the
// event_id that each database draws, and the words of an error.
func readable(raw []byte) string {
	var b strings.Builder
	var rows []string
	event := -1
	ms, _ := split(raw)
	for _, m := range ms {
		r := &reader{m.body}
		switch m.kind {
		case 'S', 'N':
		case 'T':
			var names []string
			for range r.short() {
				name := r.word()
				r.take(6)
				names = append(names, fmt.Sprintf("%s:%d", name, r.long()))
				r.take(8)
			}
			event = slices.IndexFunc(names, func(n string) bool { return strings.HasPrefix(n, "event_id:") })
			fmt.Fprintln(&b, "columns", names)
		case 'D':
			row := fields(m.body)
			if event >= 0 {
				row[event] = "?"
			}
			rows = append(rows, fmt.Sprintln("row", strings.Join(row, " | ")))
		case 'C':
			slices.Sort(rows)
			fmt.Fprintln(&b, strings.Join(rows, "")+"done", r.word())
			rows = nil
		case 'E':
			for len(r.b) > 1 {
				if code, is := strings.CutPrefix(r.word(), "C"); is {
					fmt.Fprintln(&b, "error", code)
				}
			}
		default:
			fmt.Fprintf(&b, "%c %q\n", m.kind, m.body)
		}
	}
	return b.String()
}

// reader takes values from a message.
type reader struct{ b []byte }

func (r *reader) take(n int) string { s := string(r.b[:n]); r.b = r.b[n:]; return s }
func (r *reader) short() int        { s := r.take(2); return int(s[0])<<8 | int(s[1]) }
func (r *reader) long() uint32 {
	s := r.take(4)
	return uint32(s[0])<<24 | uint32(s[1])<<16 | uint32(s[2])<<8 | uint32(s[3])
}
func (r *reader) word() string {
	s := r.take(strings.IndexByte(string(r.b), 0))
	r.take(1)
	return s
}

// dumpQueries give what database.dump writes.
var dumpQueries = []string{
	`select 'account', id, balance, 'v' || version from ledger.accounts order by id collate "C"`,
	`select 'payment', id, idempotency_key, status, amount from payments.payments order by id`,
	`select 'transfer', t.id, t.kind, t.status, (select count(*) from ledger.entries e where e.transfer_id = t.id) from ledger.transfers t order by t.id`,
}

// Report is what GET /v1/invariants says about the real Postgres.
type Report struct {
	OK             bool     `json:"ok"`
	Violations     []string `json:"violations"`
	DoublePostings int64    `json:"double_postings"`
	RepeatedKeys   int64    `json:"repeated_keys"`
	StuckPayments  int64    `json:"stuck_payments"`
}

// judge compares the tables at the end, and asks payments-api whether the money is right.
func (w *world) judge(res *Result) {
	var b strings.Builder
	for _, sql := range dumpQueries {
		for _, r := range command(w.Mirror, sql) {
			b.WriteString(strings.Join(r, " ") + "\n")
		}
	}
	res.Compared = w.compared
	if b.String() != res.final {
		res.Broken = fmt.Sprintf("the tables are different at the end\ndouble:\n%sPostgres:\n%s", res.final, b.String())
		return
	}
	if res.Has(StuckPayment) {
		time.Sleep(time.Minute) // a payment is not stuck before 30 seconds
	}
	w.mu.Lock()
	w.auditing = true
	w.mu.Unlock()
	answer := httptest.NewRecorder()
	w.boot("auditor", "api").handler.ServeHTTP(answer, httptest.NewRequest("GET", "/v1/invariants", nil))
	res.Report = new(Report)
	if err := json.Unmarshal(answer.Body.Bytes(), res.Report); err != nil || answer.Code != 200 {
		res.Broken = fmt.Sprintf("GET /v1/invariants: %d %s", answer.Code, answer.Body)
	}
}
