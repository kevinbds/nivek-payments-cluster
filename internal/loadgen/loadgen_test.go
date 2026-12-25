package loadgen

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
)

func TestTrafficIsRepeatableAndLooksReal(t *testing.T) {
	load := defaults()
	load.Fraud = 0.1
	a, b := newTraffic(7, load), newTraffic(7, load)
	const n = 20_000
	byDevice, byMerchant, customers := map[string]map[string]bool{}, map[string]int{}, map[string]bool{}
	for range n {
		p := a.next()
		if !reflect.DeepEqual(p, b.next()) {
			t.Fatal("the same seed gave other payments")
		}
		if p.Amount < 1 || p.MerchantID == "" || p.CustomerID == "" || len(p.Country) != 2 {
			t.Fatalf("%+v", p)
		}
		if byDevice[p.DeviceID] == nil {
			byDevice[p.DeviceID] = map[string]bool{}
		}
		byDevice[p.DeviceID][p.CustomerID] = true
		byMerchant[p.MerchantID]++
		customers[p.CustomerID] = true
	}
	shared := 0
	for _, who := range byDevice {
		if len(who) >= 8 {
			shared++
		}
	}
	if shared == 0 {
		t.Error("no card testing: no device paid for many customers")
	}
	if byMerchant["shop-000"] < 3*n/load.Merchants {
		t.Errorf("the first merchant has %d of %d payments, sales should be uneven", byMerchant["shop-000"], n)
	}
	if len(customers) < load.Customers*3/2 {
		t.Errorf("only %d customers: nobody new arrives", len(customers))
	}
}

// fakeAPI remembers keys, or not.
type fakeAPI struct {
	mu       sync.Mutex
	remember bool
	keys     map[string]string
	fail     int // answers 503 to so many requests first
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var p payments.Request
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		w.WriteHeader(400)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail > 0 {
		f.fail--
		w.WriteHeader(503)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	id, seen := f.keys[key]
	if !seen || !f.remember {
		id = uuid.New().String()
		f.keys[key] = id
	} else {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	w.WriteHeader(202)
	_, _ = io.WriteString(w, `{"id":"`+id+`"}`)
}

func TestLoadThroughHTTP(t *testing.T) {
	run := func(remember bool) Stats {
		target := httptest.NewServer(&fakeAPI{remember: remember, keys: map[string]string{}, fail: 5})
		defer target.Close()
		g := NewGenerator(t.Context(), target.URL, http.DefaultClient, 1)
		control := httptest.NewServer(g.Handler())
		defer control.Close()
		put := func(body string) (status int, now struct{ Stats Stats }) {
			req, _ := http.NewRequestWithContext(t.Context(), "PUT", control.URL+"/v1/load", strings.NewReader(body))
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.StatusCode == 200 {
				if err := json.NewDecoder(res.Body).Decode(&now); err != nil {
					t.Fatal(err)
				}
			}
			return res.StatusCode, now
		}
		for _, bad := range []string{`{"rate":-1}`, `{"rate":1e9}`, `{"speed":1}`, `{"customers":0}`, ``} {
			if status, _ := put(bad); status != 400 {
				t.Errorf("%s: %d", bad, status)
			}
		}
		if status, _ := put(`{"rate": 500, "duplicates": 1}`); status != 200 {
			t.Fatal(status)
		}
		var now struct{ Stats Stats }
		for end := time.Now().Add(10 * time.Second); now.Stats.Accepted+now.Stats.Replayed < 200; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%+v", now)
			}
			res, err := http.Get(control.URL + "/v1/load")
			if err != nil {
				t.Fatal(err)
			}
			_ = json.NewDecoder(res.Body).Decode(&now)
			res.Body.Close()
		}
		put(`{"rate": 0}`)
		return now.Stats
	}
	if s := run(true); s.Replayed == 0 || s.CreatedTwice != 0 || s.Failed != 0 || s.P50 <= 0 {
		t.Errorf("%+v", s)
	}
	if s := run(false); s.CreatedTwice == 0 || s.Replayed != 0 {
		t.Errorf("an API without idempotency was not noticed: %+v", s)
	}
}
