//go:build !js

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/db"
	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type fixture struct {
	*testing.T
	pool *pgxpool.Pool
	api  *Server
	url  string
}

func start(t *testing.T) *fixture {
	t.Helper()
	testkit.Postgres(t)
	pool, err := pgxx.Open(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := migrate.Up(t.Context(), pool, db.Migrations); err != nil {
		t.Fatal(err)
	}
	return serve(t, pool)
}

func serve(t *testing.T, pool *pgxpool.Pool) *fixture {
	t.Helper()
	s, err := New(pool)
	if err != nil {
		t.Fatal(err)
	}
	web := httptest.NewServer(s.Handler())
	t.Cleanup(web.Close)
	return &fixture{t, pool, s, web.URL}
}

type result struct {
	status int
	header http.Header
	body   []byte
}

func (r result) decode(t *testing.T, v any) {
	t.Helper()
	if err := json.Unmarshal(r.body, v); err != nil {
		t.Fatalf("%v: %s", err, r.body)
	}
}

func (f *fixture) call(method, path, key, kind string, body io.Reader) result {
	f.Helper()
	req, err := http.NewRequestWithContext(f.Context(), method, f.url+path, body)
	if err != nil {
		f.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if kind != "" {
		req.Header.Set("Content-Type", kind)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		f.Error(err)
		return result{}
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		f.Error(err)
	}
	return result{res.StatusCode, res.Header, b}
}

func (f *fixture) get(path string) result { return f.call("GET", path, "", "", nil) }
func (f *fixture) pay(key, body string) result {
	return f.call("POST", "/v1/payments", key, "application/json", strings.NewReader(body))
}

func (f *fixture) count(sql string, args ...any) (n int64) {
	f.Helper()
	if err := f.pool.QueryRow(f.Context(), sql, args...).Scan(&n); err != nil {
		f.Fatal(err)
	}
	return n
}

func body(customer string, amount int) string {
	return fmt.Sprintf(`{"merchant_id":"shop","customer_id":%q,"amount":%d,"currency":"BRL","method":"pix","country":"BR","device_id":"d1"}`, customer, amount)
}

func TestIdempotencyKey(t *testing.T) {
	f := start(t)
	first := f.pay("k1", body("ana", 100))
	if first.status != http.StatusAccepted || first.header.Get("Idempotent-Replayed") != "" {
		t.Fatalf("%d %s", first.status, first.body)
	}
	var p payments.Payment
	first.decode(t, &p)
	if p.Status != payments.Received || p.Amount != 100 || first.header.Get("Location") != "/v1/payments/"+p.ID {
		t.Fatalf("%+v %v", p, first.header)
	}

	// The answer stays the same after the payment moved on, and other
	// spacing is still the same body.
	if _, err := f.pool.Exec(t.Context(), "update payments.payments set status = 'scored', score = 0.5"); err != nil {
		t.Fatal(err)
	}
	again := f.pay("k1", strings.ReplaceAll(body("ana", 100), ",", ", \n"))
	if again.status != first.status || !bytes.Equal(again.body, first.body) || again.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay differs: %d %s\n%s", again.status, again.body, first.body)
	}
	if other := f.pay("k1", body("ana", 101)); other.status != http.StatusUnprocessableEntity || other.header.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("same key, other body: %d %s", other.status, other.body)
	}
	if n := f.count("select count(*) from payments.outbox where subject = 'payments.requested'"); n != 1 {
		t.Fatalf("%d events", n)
	}
}

func TestConcurrentRequestsWithTheSameKey(t *testing.T) {
	f := start(t)
	hammer := func(f *fixture, key string) map[string]int {
		var mu sync.Mutex
		ids := map[string]int{}
		var wg sync.WaitGroup
		begin := make(chan struct{})
		for range 20 {
			wg.Go(func() {
				<-begin
				r := f.pay(key, body("ana", 100))
				var p payments.Payment
				if r.status != http.StatusAccepted {
					t.Errorf("%d %s", r.status, r.body)
					return
				}
				r.decode(t, &p)
				mu.Lock()
				ids[p.ID]++
				mu.Unlock()
			})
		}
		close(begin)
		wg.Wait()
		return ids
	}
	if ids := hammer(f, "one"); len(ids) != 1 {
		t.Fatalf("%d payments with one key", len(ids))
	}
	var r report
	f.get("/v1/invariants").decode(t, &r)
	if !r.OK {
		t.Fatalf("%+v", r)
	}

	// The lab switch removes the protection, and the report notices.
	t.Setenv("LAB_DISABLE_IDEMPOTENCY", "true")
	unsafe := serve(t, f.pool)
	if ids := hammer(unsafe, "two"); len(ids) != 20 {
		t.Fatalf("%d payments without idempotency, want 20", len(ids))
	}
	unsafe.get("/v1/invariants").decode(t, &r)
	if r.OK || r.RepeatedKeys != 19 {
		t.Fatalf("%+v", r)
	}
}

// Payments that wait in the queue are late, not lost. One that lost its message
// shows although others keep coming.
func TestStuckPayments(t *testing.T) {
	testkit.NATS(t)
	f := start(t)
	q, err := natsx.Connect(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	stream, err := q.JS.Stream(t.Context(), "PAYMENTS")
	if err != nil {
		t.Fatal(err)
	}
	relay := &outbox.Relay{Pool: f.pool, Queue: q, Table: outbox.Payments}
	// send accepts payments, a minute ago, and publishes their events now.
	send := func(prefix string, n int) {
		t.Helper()
		for i := range n {
			f.pay(fmt.Sprint(prefix, i), body("ana", 100))
		}
		if _, err := f.pool.Exec(t.Context(), "update payments.payments set updated_at = now() - interval '1 minute'"); err != nil {
			t.Fatal(err)
		}
		if sent, err := relay.Round(t.Context()); err != nil || sent != n {
			t.Fatal(sent, err)
		}
	}
	// handle is what the consumers do with everything that waits.
	handle := func(prefix string) {
		t.Helper()
		for _, status := range []string{"scored", "declined"} {
			if _, err := f.pool.Exec(t.Context(), "update payments.payments set status = $1 where idempotency_key like $2 || '%'", status, prefix); err != nil {
				t.Fatal(err)
			}
		}
		if err := stream.Purge(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want int64) {
		t.Helper()
		r, err := f.api.audit.check(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if r.StuckPayments != want || r.OK != (want == 0) {
			t.Fatalf("%d payments are stuck, want %d: %+v", r.StuckPayments, want, r)
		}
	}
	send("lost", 1)
	send("a", 10)
	check(11) // nobody can ask the queue
	f.api.Connect(q)
	check(0)
	handle("a")
	send("b", 10)
	check(0) // its score may wait, for all the queue tells
	handle("b")
	send("c", 10)
	check(1)
	check(1) // c still waits
	handle("c")
	check(1)
	handle("lost")
	check(0)

	// The broker comes back without its data, and its numbers start again.
	send("d", 10)
	check(0)
	if err := q.JS.DeleteStream(t.Context(), "PAYMENTS"); err != nil {
		t.Fatal(err)
	}
	again, err := natsx.Connect(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	for i, stuck := range []int64{0, 0, 10} {
		prefix := string(rune('e' + i))
		send(prefix, 2)
		check(stuck)
		handle(prefix)
	}
}

// Whoever asks for the report may leave, even while the database is blocked.
func TestInvariantsDoNotHoldTheCaller(t *testing.T) {
	f := start(t)
	tx, err := f.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), "lock table ledger.entries in access exclusive mode"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { _, _ = f.api.audit.get(ctx) })
	for len(f.api.audit.turn) == 0 {
		time.Sleep(time.Millisecond)
	}
	impatient, leave := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer leave()
	left := make(chan error, 1)
	go func() { _, err := f.api.audit.get(impatient); left <- err }()
	select {
	case err := <-left:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the caller still waits for the check of somebody else")
	}
}

func TestBadRequests(t *testing.T) {
	f := start(t)
	good := body("ana", 100)
	for _, c := range []struct {
		name, key, kind, body string
		status                int
		field                 string
	}{
		{"no key", "", "application/json", good, 400, ""},
		{"key with spaces", "a b", "application/json", good, 400, ""},
		{"not JSON", "k", "text/plain", good, 415, ""},
		{"empty", "k", "application/json", "", 400, ""},
		{"two values", "k", "application/json", good + good, 400, ""},
		{"unknown field", "k", "application/json", strings.Replace(good, "{", `{"admin":true,`, 1), 400, "admin"},
		{"repeated field", "k", "application/json", strings.Replace(good, "{", `{"amount":1,`, 1), 400, "amount"},
		{"other case", "k", "application/json", strings.Replace(good, "amount", "Amount", 1), 400, "Amount"},
		{"fraction", "k", "application/json", strings.Replace(good, "100", "100.5", 1), 400, "amount"},
		{"amount as text", "k", "application/json", strings.Replace(good, "100", `"100"`, 1), 400, "amount"},
		{"negative", "k", "application/json", body("ana", -5), 400, "amount"},
		{"zero", "k", "application/json", body("ana", 0), 400, "amount"},
		{"bad customer", "k", "application/json", body("a;drop table", 5), 400, "customer_id"},
		{"bad method", "k", "application/json", strings.Replace(good, "pix", "cash", 1), 400, "method"},
		{"too large", "k", "application/json", strings.Replace(good, "ana", strings.Repeat("a", 20<<10), 1), 413, ""},
	} {
		r := f.call("POST", "/v1/payments", c.key, c.kind, strings.NewReader(c.body))
		var p struct {
			Type   string
			Status int
			Errors []fieldError
		}
		r.decode(t, &p)
		if r.status != c.status || p.Status != c.status || p.Type == "" || r.header.Get("Content-Type") != "application/problem+json" {
			t.Errorf("%s: %d %s", c.name, r.status, r.body)
		}
		if c.field != "" && (len(p.Errors) != 1 || p.Errors[0].Field != c.field) {
			t.Errorf("%s: the answer does not point to %q: %s", c.name, c.field, r.body)
		}
	}
	for path, status := range map[string]int{"/v1/nothing": 404, "/v1/payments/x": 404, "/v1/payments/00000000-0000-0000-0000-000000000000": 404,
		"/v1/payments?limit=0": 400, "/v1/payments?cursor=x": 400, "/v1/payments?status=x": 400, "/v1/imports/x": 404, "/v1/dead-letters": 503,
		"/v1/imports/x/errors": 404, "/v1/accounts?kind=nope": 400, "/v1/%ff": 404,
		"/v1/payments?merchant_id=%00": 400, "/v1/payments?customer_id=%ff": 400, "/v1/accounts?cursor=%00": 400, "/v1/accounts?kind=%00": 400,
		"/v1/imports/%00": 400, "/v1/imports/%00/errors": 400} {
		r := f.get(path)
		var p struct{ Status int }
		r.decode(t, &p)
		if r.status != status || p.Status != status || r.header.Get("Content-Type") != "application/problem+json" {
			t.Errorf("%s: %d %s", path, r.status, r.body)
		}
	}
	if r := f.call("DELETE", "/v1/payments", "", "", nil); r.status != 405 || r.header.Get("Allow") == "" {
		t.Errorf("DELETE: %d %v", r.status, r.header)
	}
	if n := f.count("select count(*) from payments.payments"); n != 0 {
		t.Fatalf("%d payments came out of bad requests", n)
	}
}

// The metrics take the status from the answer, also when nobody reads it.
func TestTheClientLeavesBeforeTheAnswer(t *testing.T) {
	f := start(t)
	tx, err := f.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), "lock table payments.idempotency_keys in access exclusive mode"); err != nil {
		t.Fatal(err)
	}
	ctx, leave := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer leave()
	req := httptest.NewRequestWithContext(ctx, "POST", "/v1/payments", strings.NewReader(body("ana", 100)))
	req.Header.Set("Idempotency-Key", "k")
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	f.api.Handler().ServeHTTP(w, req)
	if w.Code != clientLeft {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

func TestPagesDoNotShift(t *testing.T) {
	f := start(t)
	for i := range 25 {
		f.pay(fmt.Sprint("k", i), body(fmt.Sprint("c", i%2), i+1))
	}
	type list struct {
		Payments []payments.Payment
		Next     string `json:"next_cursor"`
	}
	seen := map[string]bool{}
	var last string
	path := "/v1/payments?limit=10"
	for pages := 1; ; pages++ {
		var l list
		f.get(path).decode(t, &l)
		for _, p := range l.Payments {
			if seen[p.ID] || (last != "" && p.ID >= last) {
				t.Fatalf("%s repeated or out of order", p.ID)
			}
			seen[p.ID], last = true, p.ID
		}
		// New payments arrive between pages.
		f.pay(fmt.Sprint("late", pages), body("late", 1))
		if l.Next == "" {
			if pages != 3 {
				t.Fatalf("%d pages", pages)
			}
			break
		}
		path = "/v1/payments?limit=10&cursor=" + l.Next
	}
	if len(seen) != 25 {
		t.Fatalf("saw %d payments", len(seen))
	}
	var l list
	f.get("/v1/payments?customer_id=c1&status=received&limit=200").decode(t, &l)
	if len(l.Payments) != 12 || l.Next != "" {
		t.Fatalf("filter returned %d", len(l.Payments))
	}
}

func TestImportWithBadRows(t *testing.T) {
	f := start(t)
	file := "\xef\xbb\xbfamount,merchant_id,customer_id,currency,method,country,device_id,idempotency_key\r\n" +
		"100,shop,ana,BRL,pix,BR,d1,\r\n" + // 2
		"\r\n" +
		"abc,shop,ana,BRL,pix,BR,d1,\r\n" + // 4: not a number
		"100,shop,ana\r\n" + // 5: columns missing
		"100,shop,\"ana,BRL,pix,BR,d1,\r\n" + // 6: quote never closes
		"100,shop," + strings.Repeat("a", 40<<10) + ",BRL,pix,BR,d1,\r\n" + // 7: too long
		"200,shop,\"bia\",BRL,card,BR,d2,own-key\r\n" + // 8
		"200,shop,bia,BRL,card,BR,d2,own-key\r\n" + // 9: repeated inside the file
		"300,shop,bia,BRL,card,BR,d2,own-key\r\n" + // 10: same key, other data
		"-1,shop,bia,XX,card,BR,d2," // 11: two problems, no line break
	var p progress
	r := f.call("POST", "/v1/payments:import", "file-1", "text/csv", strings.NewReader(file))
	r.decode(t, &p)
	if r.status != 200 || p.Status != "done" || p.Rows != 9 || p.Accepted != 2 || p.Duplicates != 1 || p.Rejected != 6 || p.Bytes != int64(len(file)) {
		t.Fatalf("%d %s", r.status, r.body)
	}
	want := map[int64]string{4: "amount", 5: "wrong number of fields", 6: "quote", 7: "longer than", 10: "idempotency key", 11: "currency"}
	for _, e := range p.Errors {
		if want[e.Line] == "" || !strings.Contains(e.Detail, want[e.Line]) {
			t.Errorf("line %d: %s", e.Line, e.Detail)
		}
		delete(want, e.Line)
	}
	if len(want) != 0 {
		t.Errorf("no error for lines %v", want)
	}
	var page struct {
		Errors []rowError
		Next   string `json:"next_cursor"`
	}
	f.get("/v1/imports/file-1/errors?limit=5").decode(t, &page)
	if len(page.Errors) != 5 || page.Next != "10" {
		t.Errorf("%+v", page)
	}

	// The same file again creates nothing.
	f.call("POST", "/v1/payments:import", "file-1", "text/csv", strings.NewReader(file)).decode(t, &p)
	if p.Accepted != 0 || p.Duplicates != 3 || p.Rejected != 6 {
		t.Fatalf("second time: %+v", p)
	}

	lines := body("caio", 7) + "\n" + `{"amount":1}` + "\n" + body("caio", 8) + "\nnot json\n"
	f.call("POST", "/v1/payments:import", "file-2", "application/x-ndjson", strings.NewReader(lines)).decode(t, &p)
	if p.Accepted != 2 || p.Rejected != 2 {
		t.Fatalf("jsonl: %+v", p)
	}
	if n := f.count("select count(*) from payments.payments"); n != 4 {
		t.Fatalf("%d payments", n)
	}

	// The error repeats the name of an unknown field, whatever is in it.
	lines = `{"a\u0000b":1}` + "\n{\"" + strings.Repeat("é", 5000) + "\":1}\n{}\n" + body("caio", 9)
	f.call("POST", "/v1/payments:import", "file-4", "application/x-ndjson", strings.NewReader(lines)).decode(t, &p)
	if p.Status != "done" || p.Accepted != 1 || p.Rejected != 3 || len(p.Errors) != 3 {
		t.Fatalf("names nobody expects: %+v", p)
	}
	if d := p.Errors[0].Detail; d != "a\ufffdb unknown object member name" {
		t.Errorf("a NUL in a name: %q", d)
	}
	if d := p.Errors[1].Detail; len(d) > 300 || !utf8.ValidString(d) || !strings.HasSuffix(d, "é... unknown object member name") {
		t.Errorf("a long name: %d bytes, %q", len(d), d)
	}
	if d := p.Errors[2].Detail; !strings.HasPrefix(d, "merchant_id must") || !strings.HasSuffix(d, "method must be card, pix or boleto") {
		t.Errorf("everything missing: %q", d)
	}
	for _, header := range []string{"amount,shoe_size\n", "amount,amount\n", "amount\n", ""} {
		if r := f.call("POST", "/v1/payments:import", "file-3", "text/csv", strings.NewReader(header)); r.status != 400 {
			t.Errorf("header %q: %d", header, r.status)
		}
	}
}

// Whatever the sort of the database does with equal keys, the first row of a
// file is the one that counts.
func TestImportKeepsTheFirstRowOfAKey(t *testing.T) {
	f := start(t)
	file := []byte("merchant_id,customer_id,amount,currency,method,country,device_id,idempotency_key\n")
	const keys = importBatch / 2 // everything in one batch
	for amount := 1; amount <= 2; amount++ {
		for key := range keys {
			file = fmt.Appendf(file, "shop,ana,%d,BRL,pix,BR,d1,%d\n", amount, key)
		}
	}
	var p progress
	f.call("POST", "/v1/payments:import", "twice", "text/csv", bytes.NewReader(file)).decode(t, &p)
	if p.Accepted != keys || p.Rejected != keys {
		t.Fatalf("%+v", p)
	}
	if n := f.count("select count(*) from payments.payments where amount = 1"); n != keys {
		t.Fatalf("the first row won %d times of %d", n, keys)
	}
}

// rows makes an endless CSV without holding it.
type rows struct {
	left    int
	n       int
	buf     []byte
	breakAt int // fails there, like a connection that drops
}

func (r *rows) Read(b []byte) (int, error) {
	for len(r.buf) == 0 {
		if r.n == 0 {
			r.buf = []byte("merchant_id,customer_id,amount,currency,method,country,device_id\n")
		} else if r.n > r.left {
			return 0, io.EOF
		} else if r.n == r.breakAt {
			return 0, errors.New("the network went away")
		} else {
			r.buf = fmt.Appendf(nil, "shop-%d,cust-%d,%d,BRL,card,BR,device-%d\n", r.n%50, r.n%5000, r.n%90000+1, r.n%7000)
		}
		r.n++
	}
	n := copy(b, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

// follow asks for the progress of an import until it is as expected.
func (f *fixture) follow(id string, ok func(progress) bool) (p progress) {
	f.Helper()
	for end := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if r := f.get("/v1/imports/" + id); r.status == http.StatusOK {
			if r.decode(f.T, &p); ok(p) {
				return p
			}
		}
		if time.Now().After(end) {
			f.Fatalf("import %s stayed at %+v", id, p)
		}
	}
}

func TestImportContinuesAfterTheConnectionDrops(t *testing.T) {
	f := start(t)
	const total = 3000
	req, _ := http.NewRequestWithContext(t.Context(), "POST", f.url+"/v1/payments:import", &rows{left: total, breakAt: 1700})
	req.Header.Set("Idempotency-Key", "big")
	req.Header.Set("Content-Type", "text/csv")
	if res, err := http.DefaultClient.Do(req); err == nil {
		res.Body.Close()
		t.Fatal("the upload should have failed")
	}
	// The status is written after the client left.
	p := f.follow("big", func(p progress) bool { return p.Status == "interrupted" })
	if p.Accepted < 1000 || p.Accepted > 1700 {
		t.Fatalf("%+v", p)
	}
	before := p.Accepted
	f.call("POST", "/v1/payments:import", "big", "text/csv", &rows{left: total}).decode(t, &p)
	if p.Status != "done" || p.Duplicates != before || p.Accepted != total-before {
		t.Fatalf("%+v, %d were there before", p, before)
	}
	if n := f.count("select count(*) from payments.payments"); n != total {
		t.Fatalf("%d payments", n)
	}
	if r := f.get("/v1/imports/big/errors"); r.status != http.StatusOK {
		t.Fatalf("an import without errors: %d %s", r.status, r.body)
	}
}

// The import must stop reading while nobody publishes, and must not keep in
// memory what it cannot store.
func TestImportIsBounded(t *testing.T) {
	t.Setenv("IMPORT_MAX_PENDING", "2000")
	f := start(t)
	f.api.patience = 2 * time.Second
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	source := &counted{r: &rows{left: 1 << 40}}
	req, _ := http.NewRequestWithContext(ctx, "POST", f.url+"/v1/payments:import", source)
	req.Header.Set("Idempotency-Key", "endless")
	req.Header.Set("Content-Type", "text/csv")
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		if res, err := http.DefaultClient.Do(req); err == nil {
			res.Body.Close()
		}
	}()
	f.follow("endless", func(p progress) bool { return p.Accepted >= 2000 })
	// Another request for the same import is refused while this one runs.
	if r := f.call("POST", "/v1/payments:import", "endless", "text/csv", &rows{left: 1}); r.status != http.StatusConflict {
		t.Fatalf("%d %s", r.status, r.body)
	}
	stable := func() int64 { // what the client managed to send once it stopped
		for last := int64(-1); ; time.Sleep(300 * time.Millisecond) {
			if n := source.count(); n == last {
				return n
			} else {
				last = n
			}
		}
	}
	sent := stable()
	if n := f.count("select count(*) from payments.outbox"); n > 2500 {
		t.Fatalf("%d events waiting, the limit is 2000 and one batch", n)
	}
	// Socket buffers hold some megabytes, never the endless file.
	if sent > 20<<20 {
		t.Fatalf("the client could send %d bytes", sent)
	}
	// Once the events leave, the import goes on.
	if _, err := f.pool.Exec(t.Context(), "update payments.outbox set published_at = now()"); err != nil {
		t.Fatal(err)
	}
	f.follow("endless", func(p progress) bool { return p.Accepted >= 3000 })
	// The client leaves while the import waits, and the import notices.
	cancel()
	<-ended
	f.follow("endless", func(p progress) bool { return p.Status == "interrupted" })
}

const oneRow = "merchant_id,customer_id,amount,currency,method,country,device_id\nshop,ana,100,BRL,pix,BR,d1\n"

// slowly starts an import whose file does not end until the test closes it.
func (f *fixture) slowly(id string) (file *io.PipeWriter, answer <-chan result) {
	f.Helper()
	body, file := io.Pipe()
	f.Cleanup(func() { _ = file.Close() })
	done := make(chan result, 1)
	go func() { done <- f.call("POST", "/v1/payments:import", id, "text/csv", body) }()
	if _, err := io.WriteString(file, oneRow); err != nil {
		f.Fatal(err)
	}
	f.follow(id, func(p progress) bool { return p.Status == "running" })
	return file, done
}

// An import belongs to one request while its file arrives, however slowly.
func TestSlowImportKeepsItsLease(t *testing.T) {
	f := start(t)
	f.api.lease = 3 * time.Second
	file, answer := f.slowly("slow")
	const lease = "select (extract(epoch from locked_until) * 1000000)::bigint from payments.imports where id = 'slow'"
	first := f.count(lease)
	for end := time.Now().Add(10 * time.Second); f.count(lease) == first; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("nobody renews the lease")
		}
	}
	if r := f.call("POST", "/v1/payments:import", "slow", "text/csv", strings.NewReader(oneRow)); r.status != http.StatusConflict {
		t.Fatalf("%d %s", r.status, r.body)
	}
	_ = file.Close()
	if r := <-answer; r.status != http.StatusOK {
		t.Fatalf("%d %s", r.status, r.body)
	}

	// A request that lost its import does not touch the progress of the new owner.
	file, answer = f.slowly("lost")
	if _, err := f.pool.Exec(t.Context(), "update payments.imports set started_at = now(), rows = 7 where id = 'lost'"); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	if r := <-answer; r.status != http.StatusConflict {
		t.Fatalf("%d %s", r.status, r.body)
	}
	var p progress
	if f.get("/v1/imports/lost").decode(t, &p); p.Status != "running" || p.Rows != 7 {
		t.Fatalf("%+v", p)
	}
}

// A client that stalls gives the import back. Only its silence counts, not the
// time that the rows take after the file arrived.
func TestStalledImport(t *testing.T) {
	t.Setenv("IMPORT_MAX_PENDING", "1")
	f := start(t)
	f.api.silence = 200 * time.Millisecond
	_, answer := f.slowly("stalled")
	select {
	case r := <-answer:
		if r.status != http.StatusRequestTimeout {
			t.Fatalf("%d %s", r.status, r.body)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the import waits forever")
	}
	f.follow("stalled", func(p progress) bool { return p.Status == "interrupted" })

	// The same before the first line, when there is no import yet.
	nothing, end := io.Pipe()
	defer end.Close()
	if r := f.call("POST", "/v1/payments:import", "silent", "text/csv", nothing); r.status != http.StatusRequestTimeout {
		t.Fatalf("%d %s", r.status, r.body)
	}

	f.pay("k", body("ana", 100)) // its event makes the import wait
	done := make(chan result, 1)
	go func() {
		// Without a line break at the end the import reads once more after it.
		done <- f.call("POST", "/v1/payments:import", "stalled", "text/csv", strings.NewReader(strings.TrimSpace(oneRow)))
	}()
	f.follow("stalled", func(p progress) bool { return p.Status == "running" })
	time.Sleep(2 * f.api.silence)
	if _, err := f.pool.Exec(t.Context(), "update payments.outbox set published_at = now()"); err != nil {
		t.Fatal(err)
	}
	var p progress
	if (<-done).decode(t, &p); p.Status != "done" || p.Accepted != 1 {
		t.Fatalf("%+v", p)
	}
}

type counted struct {
	r  io.Reader
	mu sync.Mutex
	n  int64
}

func (c *counted) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	c.mu.Lock()
	c.n += int64(n)
	c.mu.Unlock()
	return n, err
}

func (c *counted) count() int64 { c.mu.Lock(); defer c.mu.Unlock(); return c.n }

func TestDeadLetters(t *testing.T) {
	testkit.NATS(t)
	f := start(t)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	origin := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled})
	ctx, cancel := context.WithCancel(trace.ContextWithSpanContext(t.Context(), origin))
	defer cancel()
	q, err := natsx.Connect(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	f.api.Connect(q)

	// A consumer that refuses everything until it is fixed.
	var mu sync.Mutex
	fixed, handled := false, map[string]int{}
	go func() {
		_ = q.Consume(ctx, natsx.Consumer{Stream: "SCORES", Name: "picky", Subjects: []string{"payments.scored"}}, func(_ context.Context, m natsx.Message) error {
			mu.Lock()
			defer mu.Unlock()
			if !fixed {
				return natsx.Permanent(errors.New("cannot read this"))
			}
			handled[m.ID+" "+string(m.Data)]++
			return nil
		})
	}()
	for _, data := range []string{`{"n":1}`, `{"n":2}`, `not json`} {
		if err := q.Publish(ctx, "payments.scored", "id-"+data, []byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	type list struct {
		Dead []deadLetter `json:"dead_letters"`
		Next string       `json:"next_cursor"`
	}
	var l list
	for end := time.Now().Add(10 * time.Second); len(l.Dead) < 3; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%+v", l)
		}
		f.get("/v1/dead-letters").decode(t, &l)
	}
	for _, d := range l.Dead {
		if d.Consumer != "picky" || d.Subject != "payments.scored" || d.Reason != "cannot read this" || !strings.HasPrefix(d.MessageID, "id-") ||
			d.TraceID != origin.TraceID().String() {
			t.Fatalf("%+v", d)
		}
	}
	var page list
	f.get("/v1/dead-letters?limit=2").decode(t, &page)
	if len(page.Dead) != 2 || page.Dead[0].Seq != l.Dead[0].Seq || page.Next == "" {
		t.Fatalf("%+v", page)
	}
	next := page.Next
	page = list{}
	f.get("/v1/dead-letters?limit=2&cursor="+next).decode(t, &page)
	if len(page.Dead) != 1 || page.Dead[0].Seq != l.Dead[2].Seq || page.Next != "" {
		t.Fatalf("%+v", page)
	}

	mu.Lock()
	fixed = true
	mu.Unlock()
	replay := fmt.Sprintf("/v1/dead-letters/%d/replay", l.Dead[0].Seq)
	if r := f.call("POST", replay, "", "", nil); r.status != http.StatusAccepted {
		t.Fatalf("%d %s", r.status, r.body)
	}
	if r := f.call("POST", replay, "", "", nil); r.status != http.StatusNotFound {
		t.Fatalf("replayed twice: %d %s", r.status, r.body)
	}
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		mu.Lock()
		n, right := len(handled), handled["id-not json not json"]
		mu.Unlock()
		if n == 1 {
			if right != 1 {
				t.Fatalf("the handler did not see the original id: %v", handled)
			}
			break
		}
		if time.Now().After(end) {
			t.Fatal("the replayed message never arrived")
		}
	}
	page = list{}
	f.get("/v1/dead-letters").decode(t, &page)
	if len(page.Dead) != 2 {
		t.Fatalf("%d dead letters left", len(page.Dead))
	}
}
