package multiverse

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/ledger"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments/api"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments/processor"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/nats-io/nats.go"
)

// pod is one process of a service, with its own connections.
type pod struct {
	name, role string
	ctx        context.Context
	cancel     context.CancelFunc
	pool       *pgxpool.Pool
	dead       atomic.Bool
	frozen     time.Time // until then
	handler    http.Handler
	wakes      map[string]chan struct{}

	mu    sync.Mutex
	conns []*conn
}

func (p *pod) hangUp() {
	p.mu.Lock()
	conns := p.conns
	p.mu.Unlock()
	for _, c := range conns {
		c.leave()
	}
}

func (p *pod) stop() {
	p.cancel()
	p.hangUp()
	go p.pool.Close()
}

// connect is pgxx.Open with the double at the other end.
func (w *world) connect(p *pod) *pgxpool.Pool {
	cfg, err := pgxx.Config(p.name)
	if err != nil {
		panic(err)
	}
	cfg.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		if p.dead.Load() {
			return nil, errGone
		}
		c := &conn{w: w, pod: p, cut: make(chan struct{})}
		p.mu.Lock()
		defer p.mu.Unlock()
		p.conns = append(p.conns, c)
		return c, nil
	}
	// The pool takes the age of a connection from a clock that is not the one of the universe.
	cfg.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return false }
	// Nothing is prepared, and the empty caches are most of the memory of a pod.
	cfg.ConnConfig.StatementCacheCapacity, cfg.ConnConfig.DescriptionCacheCapacity = 0, 0
	pool, err := pgxpool.NewWithConfig(p.ctx, cfg)
	if err != nil {
		panic(err)
	}
	return pool
}

// boot starts what the run function of each service starts.
func (w *world) boot(name, role string) *pod {
	p := &pod{name: name, role: role}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.pool = w.connect(p)
	queue := natsx.New(w.broker, &client{w: w, pod: p})
	w.pods[name] = p
	consume := func(c natsx.Consumer, handle natsx.Handler) {
		c.Concurrency = 1
		go func() { _ = queue.Consume(p.ctx, c, handle) }()
	}
	switch role {
	case "api":
		s, err := api.New(p.pool)
		if err != nil {
			panic(err)
		}
		s.Connect(queue)
		p.handler = s.Handler()
	case "relay":
		p.wakes = map[string]chan struct{}{}
		for _, table := range []string{outbox.Payments, outbox.Ledger} {
			p.wakes[table] = make(chan struct{}, 1)
			r := &outbox.Relay{Pool: p.pool, Queue: queue, Table: table, Owner: name, Wake: p.wakes[table]}
			go func() { _ = r.Run(p.ctx) }()
		}
	case "processor":
		go func() { _ = processor.New(p.pool, queue).Consume(p.ctx, queue, 1) }()
	case "ledger":
		l, err := ledger.New(p.pool, queue)
		if err != nil {
			panic(err)
		}
		consume(natsx.Consumer{Stream: "PAYMENTS", Name: "ledger", Subjects: []string{payments.SubjectApproved}}, l.OnApproved)
	case "antifraud":
		consume(natsx.Consumer{Stream: "PAYMENTS", Name: "antifraud", Subjects: []string{payments.SubjectRequested}}, approve(queue))
	}
	return p
}

// approve is the double of the fraud model, which is a Python service. It likes everybody.
func approve(q *natsx.Client) natsx.Handler {
	return func(ctx context.Context, m natsx.Message) error {
		var ev payments.RequestedEvent
		if err := json.Unmarshal(m.Data, &ev); err != nil {
			return natsx.Permanent(err)
		}
		return q.PublishJSON(ctx, payments.SubjectScored, "scored:"+ev.PaymentID,
			payments.ScoredEvent{PaymentID: ev.PaymentID, Score: 0.02, Decision: "approve", Reasons: []string{}, Model: "multiverse"})
	}
}

// wake tells the relay about a commit, as the subject outbox.wake does.
func (w *world) wake(table string) {
	if p := w.pods["relay"]; p != nil && p.wakes != nil {
		select {
		case p.wakes[table] <- struct{}{}:
		default:
		}
	}
}

const (
	patience = 10 * time.Second // of a customer, for one answer
	attempts = 6
)

// customer is the app of who buys. Without an answer it repeats the request
// with the same key, as it should. Only the socket is missing: the handler is
// the one of payments-api.
func (w *world) customer(o Order) {
	defer func() {
		w.mu.Lock()
		w.waiting--
		w.mu.Unlock()
		w.nudge()
	}()
	body, err := json.Marshal(payments.Request{MerchantID: o.Merchant, CustomerID: o.Customer, Amount: o.Amount, Currency: "BRL", Method: "pix", Country: "BR", DeviceID: "phone-" + o.Customer})
	if err != nil {
		panic(err)
	}
	for n := 1; n <= attempts; n++ {
		if w.enter(nil, act{kind: stepSend, what: "ask for " + o.Key + ", attempt " + strconv.Itoa(n), order: o.Key, attempt: n}, nil, nil) == die {
			return
		}
		if p := w.pods["api"]; !p.dead.Load() && w.ask(p, o, body) || w.isClosing() {
			return
		}
		time.Sleep(time.Second)
	}
}

// ask sends the request and says whether an answer came that settles it.
func (w *world) ask(p *pod, o Order, body []byte) bool {
	ctx, hangUp := context.WithCancel(p.ctx)
	defer hangUp()
	got := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		r := httptest.NewRequestWithContext(ctx, "POST", "/v1/payments", bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", o.Key)
		answer := httptest.NewRecorder()
		p.handler.ServeHTTP(answer, r)
		got <- answer
	}()
	limit := time.NewTimer(patience)
	defer limit.Stop()
	select {
	case answer := <-got:
		a := act{kind: stepAnswer, what: "answer " + strconv.Itoa(answer.Code) + " to " + o.Key, order: o.Key}
		if answer.Header().Get("Idempotent-Replayed") != "" {
			a.what += " again"
		}
		switch w.enter(p, a, nil, nil) {
		case pass:
			return answer.Code < 500
		case lost:
			<-limit.C
		}
	case <-limit.C:
	case <-p.ctx.Done():
	}
	return false
}

func (w *world) isClosing() bool  { w.mu.Lock(); defer w.mu.Unlock(); return w.closing }
func (w *world) isAuditing() bool { w.mu.Lock(); defer w.mu.Unlock(); return w.auditing }

// connection is a real NATS client connected to a broker that only says hello.
// natsx asks it how big a message may be and sends outbox.wake through it. The
// rest goes through the double of JetStream. It lives outside of the universes.
var connection = sync.OnceValue(func() *nats.Conn {
	nc, err := nats.Connect("nats://universe:4222", nats.SetCustomDialer(hello{}), nats.SkipHostLookup(), nats.PingInterval(1000*time.Hour))
	if err != nil {
		panic(err)
	}
	return nc
})

type hello struct{}

func (hello) Dial(string, string) (net.Conn, error) {
	here, there := net.Pipe()
	go func() {
		_, _ = there.Write([]byte(`INFO {"server_id":"universe","version":"2.15.4","proto":1,"headers":true,"max_payload":1048576,"jetstream":true}` + "\r\n"))
		buf := make([]byte, 4096)
		for {
			n, err := there.Read(buf)
			if err != nil {
				return
			}
			if bytes.Contains(buf[:n], []byte("PING\r\n")) {
				go func() { _, _ = there.Write([]byte("PONG\r\n")) }()
			}
		}
	}()
	return here, nil
}
