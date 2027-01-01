package multiverse

import (
	"cmp"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// This file is the double of Postgres: tables in memory and transactions under
// READ COMMITTED, with a lock for each row. What the statements do is in
// statements.go, and the protocol in wire.go.

// cell is a row: the committed value and, while a transaction has the lock, the new one.
type cell[T any] struct {
	value, next *T
	by          *tx
}

type tx struct {
	db     *database
	conn   *conn
	at     time.Time // now()
	ends   []func(commit bool)
	failed bool
	waits  *tx // who has the row that this one wants
	done   bool
}

// see is the row as t sees it: what it wrote, or what is committed.
func see[T any](c *cell[T], t *tx) *T {
	switch {
	case c == nil:
		return nil
	case c.by == t:
		return c.next
	}
	return c.value
}

// taken is the error of a statement that needs a row of another transaction.
// It runs again when that one ends, and sees the new value.
type taken struct{ by *tx }

func (taken) Error() string { return "waiting for a lock" }

type pgError struct{ code, message, constraint string }

func (e *pgError) Error() string { return e.message }

// lock takes the row for t. saved runs if t commits.
func lock[T any](c *cell[T], t *tx, saved func(old, now *T)) error {
	if c.by == t {
		return nil
	}
	if c.by != nil {
		for o := c.by; o != nil; o = o.waits {
			if o == t {
				return &pgError{code: "40P01", message: "deadlock detected"}
			}
		}
		t.waits = c.by
		return taken{c.by}
	}
	c.by = t
	if c.value != nil {
		v := *c.value
		c.next = &v
	}
	t.ends = append(t.ends, func(commit bool) {
		old := c.value
		if commit {
			c.value = c.next
		}
		c.by, c.next = nil, nil
		if commit && saved != nil {
			saved(old, c.value)
		}
	})
	return nil
}

// run does one statement of t.
func (d *database) run(p part, t *tx) (answered, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	t.waits = nil
	return p.run(&query{t, p.args})
}

// finish ends t and gives back the session.
func (d *database) finish(t *tx, commit bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	t.done = true
	for _, f := range t.ends {
		f(commit)
	}
	if d.holder == t.conn {
		d.holder = nil
	}
}

// check is the trigger ledger.check_transfer, which runs before a commit.
func (d *database) check(t *tx) *pgError {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.transfers {
		if c.by != t || c.next == nil || c.value != nil {
			continue
		}
		sum := int64(0)
		for _, e := range c.next.entries {
			sum += e.amount
		}
		if sum != 0 || c.next.status == "posted" && len(c.next.entries) < 2 {
			return &pgError{"23514", "transfer " + c.next.id + " is not balanced", "transfer_balanced"}
		}
	}
	return nil
}

type accountRow struct {
	id, kind, owner, currency string
	balance, version          int64
}

type paymentRow struct {
	id, merchant, customer, currency, method, country, device, status, reason, model, key string
	amount                                                                                int64
	score                                                                                 []byte
	created, updated                                                                      time.Time
}

type keyRow struct {
	key, hash, payment string // the hash as Postgres writes a bytea
}

type transferRow struct {
	id, payment, kind, status, currency string
	entries                             []entryRow
}

type entryRow struct {
	account string
	amount  int64
}

type outboxRow struct {
	id                        int64
	event, aggregate, subject string
	payload                   string
	traceparent               []byte
	attempts                  int64
	lockedUntil               time.Time
	published                 bool
}

type outboxTable struct {
	last int64 // id
	rows []*cell[outboxRow]
}

// database is shared by every pod. Only one of them has the turn, but one that
// was just woken may look at the same time.
type database struct {
	w         *world
	mu        sync.Mutex
	holder    *conn // who has the only session
	accounts  map[string]*cell[accountRow]
	payments  map[string]*cell[paymentRow]
	keys      map[string]*cell[keyRow]
	transfers map[string]*cell[transferRow] // by dedup_key
	outboxes  map[string]*outboxTable

	// What the audit needs, added up at every commit.
	sums    map[string]int64  // of the entries of each account
	entries map[string]int64  // how many each account has
	charges map[string]int    // transfers of each order
	names   map[string]string // "payment 1", because the ids are long
	order   []string          // ids of the payments, as they were committed
	changed bool
	wrong   []Violation
}

func newDatabase(w *world) *database {
	return &database{w: w, accounts: map[string]*cell[accountRow]{}, payments: map[string]*cell[paymentRow]{},
		keys: map[string]*cell[keyRow]{}, transfers: map[string]*cell[transferRow]{},
		outboxes: map[string]*outboxTable{"payments.outbox": {}, "ledger.outbox": {}},
		sums:     map[string]int64{}, entries: map[string]int64{}, charges: map[string]int{}, names: map[string]string{}}
}

// free says whether c may use a session now.
func (d *database) free(c *conn) bool {
	return d.w.config.ManySessions || d.holder == nil || d.holder == c
}

// begin opens the transaction of a statement that came without one, or after a BEGIN.
func (d *database) begin(c *conn) *tx {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.w.config.ManySessions {
		d.holder = c
	}
	return &tx{db: d, conn: c, at: time.Now()}
}

// row is the cell of a key that may not be there yet. The lock of a unique
// index works like this too: the second insert of a key waits for the first.
func row[T any](table map[string]*cell[T], key string) *cell[T] {
	c := table[key]
	if c == nil {
		c = &cell[T]{}
		table[key] = c
	}
	return c
}

func (t *outboxTable) committed() iter.Seq2[*cell[outboxRow], *outboxRow] {
	return func(yield func(*cell[outboxRow], *outboxRow) bool) {
		for _, c := range t.rows {
			if c.value != nil && !c.value.published && !yield(c, c.value) {
				return
			}
		}
	}
}

// pending says whether an event still waits to leave.
func (d *database) pending() bool {
	for _, t := range d.outboxes {
		for range t.committed() {
			return true
		}
	}
	return false
}

// idle says whether the relay would find nothing now, whatever the transactions that are open do.
func (d *database) idle(table string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	now, t := time.Now(), d.outboxes[table]
	for _, c := range t.rows {
		if c.by != nil {
			return false
		}
	}
	for _, v := range t.committed() {
		if v.lockedUntil.Before(now) {
			return false
		}
	}
	return true
}

func wallet(customer string) string { return "customer:" + customer + ":BRL" }

func (d *database) accountSaved(old, now *accountRow) {
	if old == nil || old.balance != now.balance {
		d.w.fact(Fact{Kind: factBalance, Account: now.id, Amount: now.balance})
	}
	d.changed = true
}

func (d *database) transferSaved(_, now *transferRow) {
	for _, e := range now.entries {
		d.sums[e.account] += e.amount
		d.entries[e.account]++
	}
	d.changed = true
	if now.kind != "payment" || now.status != "posted" {
		return
	}
	order := d.payments[now.payment].value.key
	d.charges[order]++
	for _, e := range now.entries {
		d.w.fact(Fact{Kind: factEntry, Payment: d.names[now.payment], Order: order, Account: e.account, Amount: e.amount})
	}
}

func (d *database) paymentSaved(old, now *paymentRow) {
	switch {
	case old == nil:
		d.order = append(d.order, now.id)
		d.names[now.id] = "payment " + strconv.Itoa(len(d.order))
		d.w.fact(Fact{Kind: factPayment, Payment: d.names[now.id], Order: now.key, Account: wallet(now.customer), Amount: now.amount})
	case old.status != now.status:
		d.w.fact(Fact{Kind: factStatus, Payment: d.names[now.id], Order: now.key, Text: now.status})
	}
}

// audit looks for what must never happen in what is committed. GET
// /v1/invariants answers the same questions, and the tests compare both.
func (d *database) audit() []Violation {
	if !d.changed {
		return d.wrong
	}
	d.changed, d.wrong = false, nil
	for _, o := range d.w.orders {
		if n := d.charges[o.Key]; n > 1 {
			d.wrong = append(d.wrong, Violation{Kind: DoubleCharge, Order: o.Key, Account: wallet(o.Customer), Times: n, Amount: o.Amount * int64(n-1)})
		}
	}
	for id, c := range d.accounts {
		if a := c.value; a != nil && (a.balance != d.sums[id] || a.version != d.entries[id]) {
			d.wrong = append(d.wrong, Violation{Kind: WrongBalance, Account: id, Times: int(d.entries[id] - a.version), Amount: a.balance - d.sums[id]})
		}
	}
	slices.SortFunc(d.wrong, func(a, b Violation) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Order, b.Order), cmp.Compare(a.Account, b.Account))
	})
	return d.wrong
}

// stuck are the payments that stopped halfway. Ask when nothing is left to do.
func (d *database) stuck() (found []Violation) {
	for _, id := range d.order {
		if p := d.payments[id].value; !slices.Contains([]string{"settled", "failed", "declined"}, p.status) {
			found = append(found, Violation{Kind: StuckPayment, Order: p.key, Account: wallet(p.customer), Times: 1, Amount: p.amount})
		}
	}
	return found
}

func (d *database) state() *State {
	s := &State{Balances: map[string]int64{}, Sums: map[string]int64{}, Charges: maps.Clone(d.charges)}
	for id, c := range d.accounts {
		if c.value != nil {
			s.Balances[id], s.Sums[id] = c.value.balance, d.sums[id]
		}
	}
	return s
}

// dump writes the tables like dumpQueries do in Postgres.
func (d *database) dump() string {
	var b strings.Builder
	for _, id := range slices.Sorted(maps.Keys(d.accounts)) {
		if a := d.accounts[id].value; a != nil {
			fmt.Fprintf(&b, "account %s %d v%d\n", a.id, a.balance, a.version)
		}
	}
	for _, id := range slices.Sorted(slices.Values(d.order)) {
		p := d.payments[id].value
		fmt.Fprintf(&b, "payment %s %s %s %d\n", p.id, p.key, p.status, p.amount)
	}
	var transfers []string
	for _, c := range d.transfers {
		if t := c.value; t != nil {
			transfers = append(transfers, fmt.Sprintf("transfer %s %s %s %d\n", t.id, t.kind, t.status, len(t.entries)))
		}
	}
	slices.Sort(transfers)
	return b.String() + strings.Join(transfers, "")
}
