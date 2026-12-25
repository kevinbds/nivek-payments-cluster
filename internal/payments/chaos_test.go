//go:build linux

package payments_test

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/loadgen"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
)

// runAsPod turns this test binary into a service when the environment says
// so, which gives the test real processes to kill.
func runAsPod() {
	name := os.Getenv("TEST_POD")
	if name == "" {
		return
	}
	run, ok := service.Lookup(name)
	if !ok {
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	if err := run(ctx, nil); err != nil {
		fmt.Fprintln(os.Stderr, name, err)
		os.Exit(1)
	}
	os.Exit(0)
}

// pod is a process with an address of its own, since they all use port 8080.
type pod struct {
	t       *testing.T
	service string
	host    string
	env     []string
	bin     string // default this test binary
	cmd     *exec.Cmd
}

func (p *pod) start() {
	p.t.Helper()
	p.cmd = exec.Command(cmp.Or(p.bin, os.Args[0]))
	p.cmd.Env = append(append(os.Environ(), "TEST_POD="+p.service, "LISTEN_HOST="+p.host, "POD_NAME="+p.service+"-"+p.host), p.env...)
	p.cmd.Stderr = os.Stderr
	p.cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL} // no pod outlives the test
	if err := p.cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
}

func (p *pod) kill() {
	_ = p.cmd.Process.Kill()
	_ = p.cmd.Wait()
}

// stop asks nicely. An exit code other than zero also catches a data race, if
// the tests run with -race.
func (p *pod) stop() {
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	if err := p.cmd.Wait(); err != nil {
		p.t.Errorf("%s did not stop well: %v", p.service, err)
	}
}

func (p *pod) ready() bool {
	res, err := http.Get("http://" + p.host + ":8080/readyz")
	if err != nil {
		return false
	}
	_ = res.Body.Close()
	return res.StatusCode == http.StatusOK
}

// newSubnet gives each test addresses of its own.
func newSubnet() func() string {
	subnet, n := fmt.Sprintf("127.%d.%d.", 1+rand.IntN(250), rand.IntN(250)), 0
	return func() string { n++; return subnet + fmt.Sprint(n) }
}

func (p *platform) startPod(service, host string, env ...string) *pod {
	p.Helper()
	one := &pod{t: p.T, service: service, host: host, env: env}
	one.start()
	p.Cleanup(one.kill)
	return one
}

// Pods start in any order. Until the migrations are done nobody is ready and
// nobody takes a message.
func TestPodsWaitForTheSchema(t *testing.T) {
	testkit.NATS(t)
	testkit.Postgres(t)
	p := &platform{T: t}
	p.pool = p.open()
	host := newSubnet()
	var pods []*pod
	for _, service := range []string{"payments-api", "outbox-relay", "processor", "ledger"} {
		pods = append(pods, p.startPod(service, host()))
	}
	p.eventually("four pods asking for the schema", 20*time.Second, func() bool {
		return p.count("select count(distinct application_name) from pg_stat_activity where query like '%schema_migrations%' and pid <> pg_backend_pid()") == 4
	})
	for _, one := range pods {
		if one.ready() {
			t.Errorf("%s is ready without a schema", one.service)
		}
	}
	q := p.queue()
	for _, stream := range []string{"PAYMENTS", "SCORES", "LEDGER"} {
		s, err := q.JS.Stream(t.Context(), stream)
		if err != nil {
			t.Fatal(err)
		}
		if n := s.CachedInfo().State.Consumers; n != 0 {
			t.Errorf("%d consumers of %s without a schema", n, stream)
		}
	}
	migrate := p.startPod("migrate", host())
	for _, one := range append(pods, migrate) {
		p.eventually(one.service+" ready", 20*time.Second, one.ready)
		one.stop()
	}
}

// The API needs the database only. Repeated requests come from the generator,
// which notices when the protection is off.
func TestPaymentsWithoutABroker(t *testing.T) {
	testkit.Postgres(t)
	t.Setenv("OTEL_SDK_DISABLED", "true")
	t.Setenv("NATS_URL", "nats://127.0.0.1:1")
	p := connect(t)
	host := newSubnet()
	for _, off := range []string{"false", "true"} {
		api := p.startPod("payments-api", host(), "LAB_DISABLE_IDEMPOTENCY="+off)
		load := p.startPod("loadgen", host(), "PAYMENTS_URL=http://"+api.host+":8080")
		p.eventually("ready pods", 20*time.Second, func() bool { return api.ready() && load.ready() })
		p.setLoad(load, `{"rate": 100, "duplicates": 1}`)
		var s loadgen.Stats
		p.eventually("payments", 20*time.Second, func() bool { s = p.loadStats(load); return s.Accepted >= 50 })
		if s.Failed != 0 || s.Refused != 0 || (s.CreatedTwice > 0) != (off == "true") || (s.Replayed > 0) != (off == "false") {
			t.Fatalf("%+v", s)
		}
		load.stop()
		api.stop()
	}
	if n := p.count("select count(*) from payments.outbox where waiting"); n < 100 {
		t.Fatalf("%d events wait for the broker", n)
	}
}

// A key lives as long as its payment: no pod may forget it, however old it is.
func TestOldKeysStillProtect(t *testing.T) {
	testkit.Postgres(t)
	t.Setenv("OTEL_SDK_DISABLED", "true")
	t.Setenv("NATS_URL", "nats://127.0.0.1:1")
	p := connect(t)
	api := p.startPod("payments-api", newSubnet()())
	p.eventually("api ready", 20*time.Second, api.ready)
	p.url = "http://" + api.host + ":8080"
	first := p.pay("k", "ana", "shop", 100)
	for _, table := range []string{"payments", "idempotency_keys"} {
		if _, err := p.pool.Exec(t.Context(), "update payments."+table+" set created_at = created_at - interval '1 year'"); err != nil {
			t.Fatal(err)
		}
	}
	api.stop()
	api.start()
	p.eventually("api ready", 20*time.Second, api.ready)
	if again := p.pay("k", "ana", "shop", 100); again != first {
		t.Fatalf("the repeated request made payment %s, the first was %s", again, first)
	}
	api.stop()
}

func (p *platform) setLoad(load *pod, body string) {
	p.Helper()
	req, _ := http.NewRequestWithContext(p.Context(), "PUT", "http://"+load.host+":8080/v1/load", strings.NewReader(body))
	var ignored any
	if status := p.do(req, &ignored); status != http.StatusOK {
		p.Fatal(status, ignored)
	}
}

func (p *platform) loadStats(load *pod) loadgen.Stats {
	p.Helper()
	req, _ := http.NewRequestWithContext(p.Context(), "GET", "http://"+load.host+":8080/v1/load", nil)
	var answer struct{ Stats loadgen.Stats }
	p.do(req, &answer)
	return answer.Stats
}

// Without its stream a pod has nothing to do. It ends with an error, and its
// next life declares the stream again.
func TestPodsEndWhenTheirStreamIsGone(t *testing.T) {
	p := newPlatform(t)
	q := p.queue()
	host := newSubnet()
	for service, stream := range map[string]string{"processor": "LEDGER", "ledger": "PAYMENTS", "outbox-relay": "PAYMENTS"} {
		one := p.startPod(service, host())
		p.eventually(service+" ready", 20*time.Second, one.ready)
		if service != "outbox-relay" {
			p.eventually(service+" consuming", 10*time.Second, func() bool {
				s, err := q.JS.Stream(t.Context(), stream)
				return err == nil && s.CachedInfo().State.Consumers > 0
			})
		}
		if err := q.JS.DeleteStream(t.Context(), stream); err != nil {
			t.Fatal(err)
		}
		// Something for the relay to find out.
		if _, err := p.pool.Exec(t.Context(), "insert into payments.outbox (aggregate_id, subject, payload) values ($1, 'payments.requested', '{}')", service); err != nil {
			t.Fatal(err)
		}
		ended := make(chan error, 1)
		go func() { ended <- one.cmd.Wait() }()
		select {
		case err := <-ended:
			if one.cmd.ProcessState.ExitCode() != 1 {
				t.Errorf("%s: %v", service, err)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("%s goes on without its stream", service)
		}
		one.start()
		p.eventually(service+" back", 20*time.Second, func() bool {
			_, err := q.JS.Stream(t.Context(), stream)
			return err == nil && one.ready()
		})
		one.stop()
	}
}

// startBroker runs cmd/broker, the program of the nats pod.
func (p *platform) startBroker(host string) *pod {
	p.Helper()
	bin := filepath.Join(p.TempDir(), "broker")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/broker").CombinedOutput(); err != nil {
		p.Fatalf("%v: %s", err, out)
	}
	one := &pod{t: p.T, service: "nats", host: host, bin: bin, env: []string{"NATS_STORE_DIR=" + p.TempDir()}}
	one.start()
	p.Cleanup(one.kill)
	p.Setenv("NATS_URL", "nats://"+host+":4222")
	return one
}

// Under load, one pod after another gets SIGKILL, the broker included. When the dust settles every
// payment has ended, no money was lost and none was moved twice.
func TestKillPodsUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("takes half a minute")
	}
	t.Setenv("OTEL_SDK_DISABLED", "true")
	testkit.Postgres(t)
	host := newSubnet()
	p := &platform{T: t}
	broker := p.startBroker(host())
	p = connect(t)
	p.startScorer(p.queue())

	var pods []*pod
	add := func(service string, env ...string) *pod {
		one := p.startPod(service, host(), env...)
		pods = append(pods, one)
		return one
	}
	apiPod := add("payments-api")
	p.url = "http://" + apiPod.host + ":8080"
	for range 2 {
		add("outbox-relay", "OUTBOX_LEASE=3s")
		add("processor")
	}
	for i := range 3 {
		add("ledger", "LEDGER_STRATEGY="+[]string{"atomic", "optimistic", "pessimistic"}[i], "LEDGER_ACK_WAIT=3s")
	}
	victims := pods // everybody but the generator, and the broker on its turn
	load := add("loadgen", "PAYMENTS_URL="+p.url)
	for _, one := range pods {
		p.eventually(one.service+" ready", 20*time.Second, one.ready)
	}

	p.setLoad(load, `{"rate": 80, "customers": 20, "merchants": 3, "duplicates": 0.2}`)
	killed := map[string]int{}
	for i := range 15 {
		time.Sleep(400*time.Millisecond + rand.N(300*time.Millisecond)) // the pace of the disasters
		victim := victims[rand.IntN(len(victims))]
		if i%5 == 2 {
			victim = broker
		}
		victim.kill()
		victim.start()
		killed[victim.service]++
	}
	stats := p.loadStats(load)
	p.setLoad(load, `{"rate": 0}`)
	p.eventually("api ready", 20*time.Second, apiPod.ready)

	p.eventually("every payment finished", 60*time.Second, func() bool {
		return p.count("select count(*) from payments.payments where status in ('received', 'scored', 'approved')") == 0
	})
	t.Logf("killed %v, load %+v, payments %v", killed, stats, p.statuses())
	if stats.Accepted < 100 || stats.CreatedTwice != 0 {
		t.Fatalf("%+v", stats)
	}
	if r := p.invariants(); !r.OK {
		t.Fatalf("%+v", r)
	}
	if posted, settled := p.count("select count(*) from ledger.transfers where kind = 'payment' and status = 'posted'"), p.count("select count(*) from payments.payments where status = 'settled'"); posted != settled {
		t.Fatalf("%d transfers for %d settled payments", posted, settled)
	}
	for _, one := range append(pods, broker) {
		one.stop()
	}
}
