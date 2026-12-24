package logs

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"go.opentelemetry.io/otel/trace"
)

func bodies(list []*model.Log) (out []string) {
	for _, l := range list {
		out = append(out, fmt.Sprint(l.Body))
	}
	return out
}

func TestFind(t *testing.T) {
	s := New(0)
	a, b := trace.TraceID{1}, trace.TraceID{2}
	s.Add([]*model.Log{
		{Time: 3, Service: "api", Body: "third", TraceID: a, SeverityNumber: 9},
		{Time: 1, Service: "ledger", Body: "first", TraceID: a, SeverityNumber: 17},
		{Time: 4, Service: "api", Body: "fourth", SeverityNumber: 13},
	})
	s.Add([]*model.Log{{Time: 2, Service: "api", Body: "second", TraceID: b, SeverityNumber: 18}})
	for _, tc := range []struct {
		name string
		f    Filter
		want []string
	}{
		{"everything in order of time", Filter{}, []string{"first", "second", "third", "fourth"}},
		{"the last to arrive", Filter{Limit: 2}, []string{"second", "fourth"}},
		{"one trace", Filter{TraceID: a}, []string{"first", "third"}},
		{"one service", Filter{Service: "api"}, []string{"second", "third", "fourth"}},
		{"both", Filter{TraceID: a, Service: "api"}, []string{"third"}},
		{"severity", Filter{MinSeverity: 13}, []string{"first", "second", "fourth"}},
		{"the limit counts matches", Filter{MinSeverity: 17, Limit: 2}, []string{"first", "second"}},
		{"nothing", Filter{Service: "nobody"}, nil},
	} {
		if got := bodies(s.Find(tc.f)); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

// After any amount of traffic the indexes hold exactly what the store holds.
func TestEvictionKeepsIndexesRight(t *testing.T) {
	const budget = 200_000
	s := New(budget)
	rnd := rand.New(rand.NewPCG(3, 4))
	const total = 20_000
	for i := range total {
		l := &model.Log{Time: model.Millis(i), Service: fmt.Sprint("s", rnd.IntN(5)), Body: fmt.Sprint(i)}
		if rnd.IntN(3) > 0 {
			l.TraceID = trace.TraceID{1, byte(rnd.IntN(200))}
		}
		s.Add([]*model.Log{l})
		if s.Stats().Bytes > budget {
			t.Fatalf("%d bytes after %d records", s.Stats().Bytes, i)
		}
	}
	st := s.Stats()
	all := s.Find(Filter{})
	if len(all) != st.Records || st.Accepted != total || st.Evicted != int64(total-st.Records) || st.Records < 100 {
		t.Fatalf("%+v, found %d", st, len(all))
	}
	if all[len(all)-1].Body != fmt.Sprint(total-1) || all[0].Body != fmt.Sprint(total-len(all)) {
		t.Errorf("not the newest ones: %s to %s", all[0].Body, all[len(all)-1].Body)
	}
	var byTrace, traced, byService int
	for id := range s.byTrace {
		byTrace += len(s.Find(Filter{TraceID: id}))
	}
	for name := range s.byService {
		byService += len(s.Find(Filter{Service: name}))
	}
	for _, l := range all {
		if l.TraceID.IsValid() {
			traced++
		}
	}
	if byTrace != traced || byService != len(all) {
		t.Errorf("by trace %d of %d, by service %d of %d", byTrace, traced, byService, len(all))
	}
}

func TestRecordLargerThanTheStore(t *testing.T) {
	s := New(1_000)
	s.Add([]*model.Log{{Service: "x", Body: string(make([]byte, 2_000))}})
	if st := s.Stats(); st.Bytes != 0 || st.Records != 0 || len(s.byService) != 0 {
		t.Errorf("%+v", st)
	}
	s.Add([]*model.Log{{Service: "x", Body: "small"}})
	if len(s.Find(Filter{})) != 1 {
		t.Error("the store stopped working")
	}
}

func BenchmarkAdd(b *testing.B) {
	s := New(0)
	list := make([]*model.Log, 100)
	n := 0
	b.ReportAllocs()
	for b.Loop() {
		for i := range list {
			n++
			list[i] = &model.Log{Service: "api", Body: "payment moved to the next state", TraceID: trace.TraceID{byte(n), byte(n >> 8), 1}}
		}
		s.Add(list)
	}
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), "records/s")
}
