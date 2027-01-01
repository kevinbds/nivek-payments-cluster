package multiverse

import (
	"bytes"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"uuid"
)

// This file has every statement that the double of Postgres knows, by its
// text. A service that changes one, or has a new one, has to change it here
// too: until then each universe ends saying which text it does not know.

// Types of Postgres, by oid.
const (
	isBytes  = 17
	isNumber = 20
	isText   = 25
	isFloat  = 701
	isTime   = 1184
)

type column struct {
	name string
	kind uint32
}

type statement struct {
	name    string
	columns []column
	run     func(q *query) (answered, error)
	head    []byte // describes the columns in the answer
	// account says that the first argument is the account, which goes into the name of the step.
	account bool
}

// query is a statement with its arguments, inside a transaction.
type query struct {
	*tx
	args [][]byte
}

type answered struct {
	tag  string
	rows [][][]byte
}

func (q *query) text(i int) string { return string(q.args[i]) }

func (q *query) number(i int) int64 { return number(q.text(i)) }

func number(s string) int64 {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		panic(err)
	}
	return n
}

func (q *query) list(i int) []string {
	var out []string
	for _, v := range elements(q.args[i]) {
		out = append(out, string(v))
	}
	return out
}

// elements reads an array as pgx writes it: {a,"b \"c\"",NULL}.
func elements(b []byte) [][]byte {
	if len(b) < 2 || b[0] != '{' {
		panic(fmt.Sprintf("not an array: %q", b))
	}
	b = b[1 : len(b)-1]
	var out [][]byte
	for len(b) > 0 {
		if b[0] == '"' {
			v := []byte{}
			i := 1
			for ; b[i] != '"'; i++ {
				if b[i] == '\\' {
					i++
				}
				v = append(v, b[i])
			}
			out, b = append(out, v), b[i+1:]
		} else {
			i := bytes.IndexByte(b, ',')
			if i < 0 {
				i = len(b)
			}
			v := b[:i:i]
			if string(v) == "NULL" {
				v = nil
			}
			out, b = append(out, v), b[i:]
		}
		b = bytes.TrimPrefix(b, []byte(","))
	}
	return out
}

func done(verb string, n int) answered { return answered{tag: verb + " " + strconv.Itoa(n)} }

func digits(n int64) []byte { return strconv.AppendInt(nil, n, 10) }

func moment(t time.Time) []byte { return t.UTC().AppendFormat(nil, "2006-01-02 15:04:05.999999+00") }

var (
	statements = map[string]*statement{} // by folded text
	written    sync.Map                  // by the text as it came, which is faster
)

// fold makes two texts with other spaces the same.
func fold(sql string) string { return strings.Join(strings.Fields(sql), " ") }

// find returns nil for a text that the double does not know.
func find(sql string) *statement {
	if st, ok := written.Load(sql); ok {
		return st.(*statement)
	}
	st := statements[fold(sql)]
	if st != nil {
		written.Store(sql, st)
	}
	return st
}

func know(st statement, sql string) {
	st.head = frame(nil, 'T', describe(st.columns))
	if st.columns == nil {
		st.head = frame(nil, 'n', nil)
	}
	statements[fold(sql)] = &st
}

const claims = "claim events of "

func init() {
	knowAPI()
	knowOutbox("payments.outbox")
	knowOutbox("ledger.outbox")
	knowProcessor()
	knowTransfers()
	knowBalances()
}

func knowAPI() {
	know(statement{name: "keep the idempotency key", columns: []column{{"payment_id", isText}, {"created_at", isTime}}, run: func(q *query) (answered, error) {
		keys, hashes, ids := q.list(0), q.list(1), q.list(2)
		var r answered
		for _, k := range keys {
			if err := lock(row(q.db.keys, k), q.tx, nil); err != nil {
				return r, err
			}
		}
		for i, k := range keys {
			if c := q.db.keys[k]; c.next == nil {
				c.next = &keyRow{key: k, hash: hashes[i], payment: ids[i]}
				r.rows = append(r.rows, [][]byte{[]byte(ids[i]), moment(q.at)})
			}
		}
		r.tag = done("INSERT 0", len(r.rows)).tag
		return r, nil
	}}, `insert into payments.idempotency_keys (key, request_hash, payment_id)
		select key, hash, id from unnest($1::text[], $2::bytea[], $3::uuid[]) with ordinality as t (key, hash, id, n) order by key, n
		on conflict do nothing returning payment_id::text, created_at`)

	know(statement{name: "accept without looking at the key", columns: []column{{"id", isText}, {"now", isTime}}, run: func(q *query) (answered, error) {
		var r answered
		for _, id := range q.list(0) {
			r.rows = append(r.rows, [][]byte{[]byte(id), moment(q.at)})
		}
		r.tag = done("SELECT", len(r.rows)).tag
		return r, nil
	}}, `select id::text, now() from unnest($1::uuid[]) as t (id)`)

	know(statement{name: "create the payment", run: func(q *query) (answered, error) {
		ids, merchants, customers, amounts, currencies := q.list(0), q.list(1), q.list(2), q.list(3), q.list(4)
		methods, countries, devices, keys := q.list(5), q.list(6), q.list(7), q.list(8)
		for i, id := range ids {
			c := row(q.db.payments, id)
			if err := lock(c, q.tx, q.db.paymentSaved); err != nil {
				return answered{}, err
			}
			c.next = &paymentRow{id: id, merchant: merchants[i], customer: customers[i], amount: number(amounts[i]), currency: currencies[i],
				method: methods[i], country: countries[i], device: devices[i], status: "received", key: keys[i], created: q.at, updated: q.at}
		}
		return done("INSERT 0", len(ids)), nil
	}}, `insert into payments.payments
		(id, merchant_id, customer_id, amount, currency, method, country, device_id, idempotency_key, created_at, updated_at)
		select *, $10::timestamptz, $10::timestamptz
		from unnest($1::uuid[], $2::text[], $3::text[], $4::bigint[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[])`)

	know(statement{name: "start its history", run: func(q *query) (answered, error) { return done("INSERT 0", len(q.list(0))), nil }},
		`insert into payments.transitions (payment_id, status, trace_id, at)
		select id, $2, nullif($3, ''), $4 from unnest($1::uuid[]) as t (id)`)

	know(statement{name: "find the payment of the key", columns: []column{{"key", isText}, {"request_hash", isBytes}, {"id", isText}, {"merchant_id", isText}, {"customer_id", isText},
		{"amount", isNumber}, {"currency", isText}, {"method", isText}, {"country", isText}, {"device_id", isText}, {"created_at", isTime}}, run: func(q *query) (answered, error) {
		var r answered
		for _, k := range q.list(0) {
			key := see(q.db.keys[k], q.tx)
			if key == nil {
				continue
			}
			if p := see(q.db.payments[key.payment], q.tx); p != nil {
				r.rows = append(r.rows, [][]byte{[]byte(key.key), []byte(key.hash), []byte(p.id), []byte(p.merchant), []byte(p.customer),
					digits(p.amount), []byte(p.currency), []byte(p.method), []byte(p.country), []byte(p.device), moment(p.created)})
			}
		}
		r.tag = done("SELECT", len(r.rows)).tag
		return r, nil
	}}, `select k.key, k.request_hash, p.id::text, p.merchant_id, p.customer_id, p.amount, p.currency, p.method, p.country, p.device_id, p.created_at
		from payments.idempotency_keys k join payments.payments p on p.id = k.payment_id where k.key = any($1)`)
}

func knowOutbox(table string) {
	know(statement{name: "put an event in " + table, run: func(q *query) (answered, error) {
		t := q.db.outboxes[table]
		aggregates, subjects, payloads, traces := q.list(0), q.list(1), q.list(2), elements(q.args[3])
		for i := range aggregates {
			t.last++
			c := &cell[outboxRow]{}
			_ = lock(c, q.tx, nil)
			c.next = &outboxRow{id: t.last, event: uuid.New().String(), aggregate: aggregates[i], subject: subjects[i], payload: payloads[i], traceparent: traces[i]}
			t.rows = append(t.rows, c)
		}
		q.ends = append(q.ends, func(commit bool) {
			if commit {
				q.db.w.wake(table)
			}
		})
		return done("INSERT 0", len(aggregates)), nil
	}}, `insert into `+table+` (aggregate_id, subject, payload, traceparent)
		select * from unnest($1::text[], $2::text[], $3::json[], $4::text[])`)

	know(statement{name: claims + table, columns: []column{{"id", isNumber}, {"event_id", isText}, {"subject", isText}, {"payload", isText}, {"coalesce", isText}}, run: func(q *query) (answered, error) {
		limit, lease := int(q.number(0)), time.Duration(q.number(2))*time.Millisecond
		var r answered
		older := map[string]bool{} // aggregates with an event before this one
		for _, c := range q.db.outboxes[table].rows {
			v := see(c, q.tx)
			if v == nil || v.published {
				continue
			}
			first := !older[v.aggregate]
			older[v.aggregate] = true
			if !first || c.by != nil && c.by != q.tx || !v.lockedUntil.Before(q.at) { // not the first, skip locked, leased
				continue
			}
			if len(r.rows) == limit {
				break
			}
			_ = lock(c, q.tx, nil)
			c.next.lockedUntil = q.at.Add(lease)
			c.next.attempts++
			r.rows = append(r.rows, [][]byte{digits(v.id), []byte(v.event), []byte(v.subject), []byte(v.payload), append([]byte{}, v.traceparent...)})
		}
		r.tag = done("UPDATE", len(r.rows)).tag
		return r, nil
	}}, `with head as (
			select id from `+table+` o
			where waiting
			  and (locked_until is null or locked_until < now())
			  and not exists (select from `+table+` older
			                  where older.aggregate_id = o.aggregate_id and older.id < o.id and older.waiting)
			order by id limit $1
			for update skip locked)
		update `+table+` o
		set locked_by = $2, locked_until = now() + $3 * interval '1 millisecond', attempts = attempts + 1
		from head where o.id = head.id
		returning o.id, o.event_id::text, o.subject, o.payload::text, coalesce(o.traceparent, '')`)

	mark := func(where func(v *outboxRow) bool, set func(q *query, v *outboxRow)) func(q *query) (answered, error) {
		return func(q *query) (answered, error) {
			n, ids := 0, q.list(0)
			for _, c := range q.db.outboxes[table].rows {
				if v := see(c, q.tx); v == nil || !where(v) || !slices.Contains(ids, strconv.FormatInt(v.id, 10)) {
					continue
				}
				if err := lock(c, q.tx, nil); err != nil {
					return answered{}, err
				}
				set(q, c.next)
				n++
			}
			return done("UPDATE", n), nil
		}
	}
	know(statement{name: "mark as sent in " + table, run: mark(func(*outboxRow) bool { return true }, func(_ *query, v *outboxRow) { v.published, v.lockedUntil = true, time.Time{} })},
		`update `+table+` set published_at = now(), locked_by = null, locked_until = null where id = any($1)`)
	know(statement{name: "try again later in " + table, run: mark(func(v *outboxRow) bool { return !v.published }, func(q *query, v *outboxRow) {
		v.lockedUntil = q.at.Add(time.Duration(min(1<<min(v.attempts, 5), 30)) * 100 * time.Millisecond)
	})}, `update `+table+` set locked_by = null, locked_until = now() + least(power(2, least(attempts, 5)), 30) * interval '100 milliseconds'
		where id = any($1) and waiting`)
}

func knowProcessor() {
	know(statement{name: "lock the payment", columns: []column{{"id", isText}, {"merchant_id", isText}, {"customer_id", isText}, {"amount", isNumber}, {"currency", isText}, {"method", isText},
		{"country", isText}, {"device_id", isText}, {"status", isText}, {"coalesce", isText}, {"score", isFloat}, {"coalesce", isText}, {"created_at", isTime}, {"updated_at", isTime}}, run: func(q *query) (answered, error) {
		c := q.db.payments[q.text(0)]
		if see(c, q.tx) == nil {
			return done("SELECT", 0), nil
		}
		if err := lock(c, q.tx, q.db.paymentSaved); err != nil {
			return answered{}, err
		}
		p := c.next
		return answered{tag: "SELECT 1", rows: [][][]byte{{[]byte(p.id), []byte(p.merchant), []byte(p.customer), digits(p.amount), []byte(p.currency), []byte(p.method),
			[]byte(p.country), []byte(p.device), []byte(p.status), []byte(p.reason), p.score, []byte(p.model), moment(p.created), moment(p.updated)}}}, nil
	}}, `select id::text, merchant_id, customer_id, amount, currency, method, country, device_id, status,
		coalesce(reason, ''), score, coalesce(model, ''), created_at, updated_at from payments.payments where id = $1 for update`)

	// The trigger payments.check_status.
	next := map[string][]string{"received": {"scored"}, "scored": {"approved", "declined"}, "approved": {"settled", "failed"}}
	know(statement{name: "change the status of the payment", columns: []column{{"updated_at", isTime}}, run: func(q *query) (answered, error) {
		c := q.db.payments[q.text(0)]
		if see(c, q.tx) == nil {
			return done("SELECT", 0), nil
		}
		if err := lock(c, q.tx, q.db.paymentSaved); err != nil {
			return answered{}, err
		}
		p, to := c.next, q.text(1)
		if p.status != to && !slices.Contains(next[p.status], to) {
			return answered{}, &pgError{"23514", fmt.Sprintf("payment %s cannot go from %s to %s", p.id, p.status, to), "payment_status_moves"}
		}
		p.status, p.reason, p.score, p.model, p.updated = to, q.text(2), q.args[3], q.text(4), time.Now()
		return answered{tag: "SELECT 1", rows: [][][]byte{{moment(p.updated)}}}, nil
	}}, `with moved as (
			update payments.payments set status = $2, reason = nullif($3, ''), score = $4, model = nullif($5, ''), updated_at = clock_timestamp()
			where id = $1 returning id, updated_at),
		noted as (
			insert into payments.transitions (payment_id, status, reason, trace_id, at)
			select id, $2, nullif($3, ''), nullif($6, ''), updated_at from moved)
		select updated_at from moved`)
}

func knowTransfers() {
	insert := func(repeated *pgError, transfer func(q *query) transferRow) func(q *query) (answered, error) {
		return func(q *query) (answered, error) {
			c := row(q.db.transfers, q.text(1))
			if err := lock(c, q.tx, q.db.transferSaved); err != nil {
				return answered{}, err
			}
			if c.next != nil && repeated != nil {
				return answered{}, repeated
			}
			if c.next != nil {
				return done("INSERT 0", 0), nil
			}
			t := transfer(q)
			c.next = &t
			return done("INSERT 0", 1), nil
		}
	}
	know(statement{name: "record the opening balance", run: insert(&pgError{"23505", "the wallet has an opening balance", "transfers_dedup_key_key"}, func(q *query) transferRow {
		return transferRow{id: q.text(0), kind: "opening", status: "posted", currency: q.text(2)}
	})}, `insert into ledger.transfers (id, dedup_key, kind, status, currency) values ($1, $2, 'opening', 'posted', $3)`)
	know(statement{name: "record the transfer", run: insert(nil, func(q *query) transferRow {
		return transferRow{id: q.text(0), payment: q.text(2), kind: "payment", status: "posted", currency: q.text(3)}
	})}, `insert into ledger.transfers (id, dedup_key, payment_id, kind, status, currency)
		values ($1, $2, $3, 'payment', 'posted', $4) on conflict (dedup_key) do nothing`)
	know(statement{name: "record the refusal", run: insert(nil, func(q *query) transferRow {
		return transferRow{id: q.text(0), payment: q.text(2), kind: "payment", status: "rejected", currency: q.text(4)}
	})}, `insert into ledger.transfers (id, dedup_key, payment_id, kind, status, reason, currency)
		values ($1, $2, $3, 'payment', 'rejected', $4, $5) on conflict (dedup_key) do nothing`)

	know(statement{name: "record the entries", run: func(q *query) (answered, error) {
		accounts, amounts := q.list(1), q.list(2)
		for _, c := range q.db.transfers {
			if c.by != q.tx || c.next == nil || c.next.id != q.text(0) {
				continue
			}
			for i, a := range accounts {
				c.next.entries = append(c.next.entries, entryRow{a, number(amounts[i])})
			}
			return done("INSERT 0", len(accounts)), nil
		}
		return answered{}, &pgError{"23503", "the entries have no transfer", "entries_transfer_id_fkey"}
	}}, `insert into ledger.entries (transfer_id, account_id, amount) select $1, * from unnest($2::text[], $3::bigint[])`)
}

func knowBalances() {
	know(statement{name: "count the accounts", columns: []column{{"count", isNumber}}, run: func(q *query) (answered, error) {
		n := int64(0)
		for _, id := range q.list(0) {
			if see(q.db.accounts[id], q.tx) != nil {
				n++
			}
		}
		return answered{tag: "SELECT 1", rows: [][][]byte{{digits(n)}}}, nil
	}}, `select count(*) from ledger.accounts where id = any($1)`)

	know(statement{name: "open the account", account: true, run: func(q *query) (answered, error) {
		c := row(q.db.accounts, q.text(0))
		if see(c, q.tx) != nil {
			return done("INSERT 0", 0), nil
		}
		if err := lock(c, q.tx, q.db.accountSaved); err != nil {
			return answered{}, err
		}
		kind, _, _ := strings.Cut(q.text(0), ":")
		c.next = &accountRow{id: q.text(0), kind: kind, owner: q.text(1), currency: q.text(2)}
		return done("INSERT 0", 1), nil
	}}, `insert into ledger.accounts (id, kind, owner, currency) values ($1, split_part($1, ':', 1), $2, $3) on conflict do nothing`)

	// change updates an account where a condition holds. It is checked again
	// after a wait, on the value that the other transaction left.
	change := func(where func(q *query, a *accountRow) bool, set func(q *query, a *accountRow)) func(q *query) (answered, error) {
		return func(q *query) (answered, error) {
			c := q.db.accounts[q.text(0)]
			if a := see(c, q.tx); a == nil || !where(q, a) {
				return done("UPDATE", 0), nil
			}
			if err := lock(c, q.tx, q.db.accountSaved); err != nil {
				return answered{}, err
			}
			set(q, c.next)
			if c.next.kind == "customer" && c.next.balance < 0 {
				return answered{}, &pgError{"23514", "the wallet has no money for this", "wallet_not_negative"}
			}
			return done("UPDATE", 1), nil
		}
	}
	always := func(*query, *accountRow) bool { return true }
	add := func(q *query, a *accountRow) { a.balance += q.number(1); a.version++ }
	write := func(q *query, a *accountRow) { a.balance, a.version = q.number(1), q.number(2) }
	know(statement{name: "add to the balance if there is money", account: true, run: change(func(q *query, a *accountRow) bool {
		return a.kind != "customer" || a.balance+q.number(1) >= 0
	}, add)}, `update ledger.accounts set balance = balance + $2, version = version + 1, updated_at = now()
		where id = $1 and (kind <> 'customer' or balance + $2 >= 0)`)
	know(statement{name: "add to the balance", account: true, run: change(always, add)},
		`update ledger.accounts set balance = balance + $2, version = version + 1, updated_at = now() where id = $1`)
	know(statement{name: "write the balance", account: true, run: change(always, write)},
		`update ledger.accounts set balance = $2, version = $3, updated_at = now() where id = $1`)
	know(statement{name: "write the balance if nobody changed it", account: true, run: change(func(q *query, a *accountRow) bool { return a.version == q.number(2)-1 }, write)},
		`update ledger.accounts set balance = $2, version = $3, updated_at = now() where id = $1 and version = $3 - 1`)

	balance := []column{{"id", isText}, {"kind", isText}, {"balance", isNumber}, {"version", isNumber}}
	read := func(a *accountRow) answered {
		if a == nil {
			return done("SELECT", 0)
		}
		return answered{tag: "SELECT 1", rows: [][][]byte{{[]byte(a.id), []byte(a.kind), digits(a.balance), digits(a.version)}}}
	}
	know(statement{name: "read the balance", account: true, columns: balance, run: func(q *query) (answered, error) {
		return read(see(q.db.accounts[q.text(0)], q.tx)), nil
	}}, `select id, kind, balance, version from ledger.accounts where id = $1`)
	know(statement{name: "lock and read the balance", account: true, columns: balance, run: func(q *query) (answered, error) {
		c := q.db.accounts[q.text(0)]
		if see(c, q.tx) == nil {
			return read(nil), nil
		}
		if err := lock(c, q.tx, q.db.accountSaved); err != nil {
			return answered{}, err
		}
		return read(c.next), nil
	}}, `select id, kind, balance, version from ledger.accounts where id = $1 for update`)
}
