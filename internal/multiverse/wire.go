package multiverse

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

// conn is what pgx gets when it dials. It speaks the protocol of Postgres, and
// each round trip waits for its turn. The code of the services ends here.
type conn struct {
	w       *world
	pod     *pod
	started bool
	open    bool // the client sent BEGIN
	in, out []byte
	stack   []Place   // who sent what is in
	shadow  *mirrored // the same session in the real Postgres

	mu   sync.Mutex
	cut  chan struct{} // closed when pgx stops waiting
	gone bool
	tx   *tx
}

var errTimeout = fmt.Errorf("i/o timeout: %w", os.ErrDeadlineExceeded)

func (c *conn) Write(b []byte) (int, error) {
	if c.isGone() {
		return 0, errGone
	}
	if c.w.Record {
		c.stack = here()
	}
	c.in = append(c.in, b...)
	return len(b), nil
}

func (c *conn) Read(b []byte) (int, error) {
	// natsx turns a panic in a handler into a retry, which would hide a mistake made here.
	defer func() {
		if r := recover(); r != nil {
			c.w.broken = fmt.Sprint("the double of Postgres broke: ", r)
			panic(r)
		}
	}()
	for len(c.out) == 0 {
		if c.isGone() {
			return 0, errGone
		}
		if err := c.answer(); err != nil {
			return 0, err
		}
	}
	n := copy(b, c.out)
	c.out = c.out[n:]
	return n, nil
}

func (c *conn) Close() error { c.leave(); return nil }

func (c *conn) isGone() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.gone }

// leave is what Postgres does when a connection breaks: it undoes what was open.
func (c *conn) leave() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gone {
		return
	}
	c.gone = true
	if c.tx != nil {
		c.w.db.finish(c.tx, false)
		c.tx = nil
		c.shadow.rollback()
	}
}

func (c *conn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.IsZero() {
		c.cut = make(chan struct{})
	} else if !t.After(time.Now()) && !isClosed(c.cut) {
		close(c.cut)
	}
	return nil
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func (c *conn) SetReadDeadline(t time.Time) error { return c.SetDeadline(t) }
func (c *conn) SetWriteDeadline(time.Time) error  { return nil }
func (c *conn) LocalAddr() net.Addr               { return addr{} }
func (c *conn) RemoteAddr() net.Addr              { return addr{} }

type addr struct{}

func (addr) Network() string { return "universe" }
func (addr) String() string  { return "postgres:5432" }

// message is one message of the protocol.
type message struct {
	kind byte
	body []byte
}

func frame(b []byte, kind byte, body []byte) []byte {
	b = append(b, kind)
	b = binary.BigEndian.AppendUint32(b, uint32(len(body)+4))
	return append(b, body...)
}

// split cuts a whole number of messages. rest is an incomplete one.
func split(b []byte) (ms []message, rest []byte) {
	for len(b) >= 5 {
		n := int(binary.BigEndian.Uint32(b[1:])) + 1
		if len(b) < n {
			break
		}
		ms = append(ms, message{b[0], b[5:n]})
		b = b[n:]
	}
	return ms, b
}

var greeting = func() []byte {
	b := frame(nil, 'R', []byte{0, 0, 0, 0})
	for _, p := range []string{"server_version\x0019", "client_encoding\x00UTF8", "standard_conforming_strings\x00on", "DateStyle\x00ISO, MDY", "TimeZone\x00UTC", "integer_datetimes\x00on"} {
		b = frame(b, 'S', []byte(p+"\x00"))
	}
	b = frame(b, 'K', make([]byte, 8))
	return frame(b, 'Z', []byte{'I'})
}()

// request is what goes to Postgres in one round trip.
type request struct {
	raw    []byte
	simple string // commit or rollback
	parts  []part
	// unknown is for Mirror only: the double has no answer.
	unknown bool
}

type part struct {
	*statement
	sql  string
	args [][]byte
}

// next takes a request out of what pgx wrote. ok is false while there is none.
func (c *conn) next() (r request, ok bool, err error) {
	ms, rest := split(c.in)
	if len(ms) == 0 || !strings.ContainsRune("SQX", rune(ms[len(ms)-1].kind)) {
		return r, false, nil
	}
	r.raw, c.in = c.in[:len(c.in)-len(rest)], rest
	var p part
	for _, m := range ms {
		switch m.kind {
		case 'X':
			c.leave()
			return r, false, errGone
		case 'Q':
			r.simple = string(m.body[:len(m.body)-1])
			if r.simple != "begin" && r.simple != "commit" && r.simple != "rollback" {
				return r, true, unknown(r.simple)
			}
		case 'P':
			_, sql, _ := bytes.Cut(m.body, []byte{0})
			p.sql = string(sql[:bytes.IndexByte(sql, 0)])
			if p.statement = find(p.sql); p.statement == nil {
				return r, true, unknown(p.sql)
			}
		case 'B':
			if p.args, err = arguments(m.body); err != nil {
				return r, true, err
			}
			r.parts = append(r.parts, p)
		}
	}
	return r, true, nil
}

func unknown(sql string) error {
	return fmt.Errorf("the double of Postgres does not know this statement. Teach it in internal/multiverse/statements.go, and let TestMirror compare them:\n%s", sql)
}

// arguments reads a Bind message.
func arguments(b []byte) ([][]byte, error) {
	for range 2 { // the names of the portal and of the statement
		b = b[bytes.IndexByte(b, 0)+1:]
	}
	count := func() int { n := int(binary.BigEndian.Uint16(b)); b = b[2:]; return n }
	for range count() {
		if count() != 0 {
			return nil, errors.New("the double of Postgres only reads arguments in text")
		}
	}
	args := make([][]byte, count())
	for i := range args {
		size := int32(binary.BigEndian.Uint32(b))
		b = b[4:]
		if size >= 0 {
			args[i], b = b[:size:size], b[size:]
		}
	}
	return args, nil
}

func (r request) act(stack []Place) act {
	a := act{kind: stepDB, what: r.simple, stack: stack}
	if r.simple != "" {
		a.sql = []SQL{{Text: r.simple, Args: []*string{}}}
		return a
	}
	var names []string
	for _, p := range r.parts {
		name := p.name
		if p.account {
			name += " " + string(p.args[0])
		}
		names = append(names, name)
		s := SQL{Text: p.sql, Args: make([]*string, len(p.args))}
		for i, v := range p.args {
			if v != nil {
				s.Args[i] = new(string(v))
			}
		}
		a.sql = append(a.sql, s)
	}
	a.what = strings.Join(names, "; ")
	return a
}

// answer waits for a request and for its turn, and leaves the answer ready to read.
func (c *conn) answer() error {
	if !c.started {
		if len(c.in) < 4 {
			return c.idle()
		}
		c.in = c.in[binary.BigEndian.Uint32(c.in):]
		c.started, c.out = true, greeting
		return nil
	}
	r, ok, err := c.next()
	if err != nil && ok && c.w.isAuditing() {
		r.unknown, err = true, nil
	} else if err != nil && ok {
		c.w.broken = err.Error()
	}
	if err != nil {
		return err
	}
	if !ok {
		return c.idle()
	}
	if r.simple == "begin" { // nothing happens until the first statement
		c.open = true
		c.out = frame(frame(nil, 'C', []byte("BEGIN\x00")), 'Z', []byte{'T'})
		return nil
	}
	if out := c.nothingToClaim(r); out != nil {
		c.out = out
		return nil
	}
	db, cut := c.w.db, c.deadline()
	var a act
	if !r.unknown {
		a = r.act(c.stack)
	}
	v := c.w.enter(c.pod, a, func() bool { return db.free(c) }, cut)
	if v == die {
		return c.failure(cut)
	}
	at, began := c.begin(r)
	var out []byte
	if r.unknown {
		c.finish(false)
	} else if out, err = c.execute(r, cut); err != nil {
		return err
	}
	if c.w.Mirror != nil {
		if c.shadow == nil {
			c.shadow = &mirrored{w: c.w}
		}
		if out, err = c.shadow.check(r, at, began, out); err != nil {
			c.w.broken = err.Error()
			return err
		}
	}
	if v == lost {
		c.leave()
		return errGone
	}
	c.out = out
	return nil
}

// idle waits for the end: pgx reads ahead while it writes.
func (c *conn) idle() error {
	cut := c.deadline()
	select {
	case <-cut:
	case <-c.pod.ctx.Done():
	}
	return c.failure(cut)
}

func (c *conn) deadline() <-chan struct{} { c.mu.Lock(); defer c.mu.Unlock(); return c.cut }

func (c *conn) failure(cut <-chan struct{}) error {
	if !c.isGone() && isClosed(cut) {
		return errTimeout
	}
	return errGone
}

// nothingToClaim answers the relay when no event waits. It asks many times a
// second, and the same code runs, but a question that changes nothing is not a
// step and does not wait for a turn.
func (c *conn) nothingToClaim(r request) []byte {
	if len(r.parts) == 0 || c.pod.dead.Load() {
		return nil
	}
	p := r.parts[0]
	table, claim := strings.CutPrefix(p.name, claims)
	if !claim || !c.w.db.idle(table) {
		return nil
	}
	return frame(frame(append(accepted(), p.head...), 'C', []byte("UPDATE 0\x00")), 'Z', []byte{'I'})
}

// begin makes sure there is a transaction. It returns its time, and whether the client asked for it.
func (c *conn) begin(r request) (at time.Time, asked bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tx == nil && r.simple == "" {
		c.tx = c.w.db.begin(c)
	}
	if c.tx == nil {
		return time.Now(), c.open
	}
	return c.tx.at, c.open
}

func (c *conn) finish(commit bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tx != nil {
		c.w.db.finish(c.tx, commit)
		c.tx = nil
	}
}

func accepted() []byte { return frame(frame(nil, '1', nil), '2', nil) }

// execute runs a request in the double and writes the answer as Postgres does.
func (c *conn) execute(r request, cut <-chan struct{}) ([]byte, error) {
	db, t := c.w.db, c.tx
	if r.simple != "" {
		c.open = false
		word, commit := "ROLLBACK", r.simple == "commit" && (t == nil || !t.failed)
		if commit {
			if err := db.check(t); err != nil {
				c.finish(false)
				return frame(refusal(nil, err), 'Z', []byte{'I'}), nil
			}
			word = "COMMIT"
		}
		c.finish(commit)
		return frame(frame(nil, 'C', []byte(word+"\x00")), 'Z', []byte{'I'}), nil
	}
	var out []byte
	for _, p := range r.parts {
		if t.failed {
			out = refusal(out, &pgError{code: "25P02", message: "the transaction failed before"})
			break
		}
		answer, err := db.run(p, t)
		for {
			wait, blocked := errors.AsType[taken](err)
			if !blocked {
				break
			}
			if c.w.enter(c.pod, act{kind: stepLock, what: p.name}, func() bool { return wait.by.done }, cut) == die {
				return nil, c.failure(cut)
			}
			answer, err = db.run(p, t)
		}
		out = append(append(out, accepted()...), p.head...)
		if pg, ok := errors.AsType[*pgError](err); ok {
			t.failed = true
			out = refusal(out, pg)
			break
		}
		for _, row := range answer.rows {
			out = frame(out, 'D', values(row))
		}
		out = frame(out, 'C', append([]byte(answer.tag), 0))
	}
	status := byte('T')
	switch {
	case !c.open: // without BEGIN, the end of the request commits
		status = 'I'
		err := db.check(t)
		if err != nil && !t.failed {
			out = refusal(out, err)
		}
		c.finish(!t.failed && err == nil)
	case t.failed:
		status = 'E'
	}
	return frame(out, 'Z', []byte{status}), nil
}

func refusal(out []byte, e *pgError) []byte {
	b := []byte("SERROR\x00VERROR\x00C" + e.code + "\x00M" + e.message + "\x00")
	if e.constraint != "" {
		b = append(b, "n"+e.constraint+"\x00"...)
	}
	return frame(out, 'E', append(b, 0))
}

// describe writes the body of a RowDescription.
func describe(columns []column) []byte {
	b := binary.BigEndian.AppendUint16(nil, uint16(len(columns)))
	for _, c := range columns {
		b = append(append(b, c.name...), 0)
		b = append(b, 0, 0, 0, 0, 0, 0) // no table
		b = binary.BigEndian.AppendUint32(b, c.kind)
		b = append(b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0) // any size, in text
	}
	return b
}

// values writes the body of a DataRow.
func values(row [][]byte) []byte {
	b := binary.BigEndian.AppendUint16(nil, uint16(len(row)))
	for _, v := range row {
		if v == nil {
			b = append(b, 0xff, 0xff, 0xff, 0xff)
			continue
		}
		b = append(binary.BigEndian.AppendUint32(b, uint32(len(v))), v...)
	}
	return b
}
