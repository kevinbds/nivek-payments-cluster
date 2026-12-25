package telemetry

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"go.opentelemetry.io/otel/trace"
)

const (
	maxReaders = 16
	// A reader that falls this far behind is disconnected. It can connect
	// again; memory lost to a stalled one does not come back.
	maxBacklog = 1 << 20
)

// hub hands finished spans and logs to whoever is watching. Ingestion never
// waits for a reader.
type hub struct {
	writeTimeout time.Duration // for one batch

	mu      sync.Mutex
	readers map[*reader]struct{}
	dropped int64
}

type reader struct {
	service string
	traceID trace.TraceID

	mu      sync.Mutex
	backlog bytes.Buffer
	slow    bool
	wake    chan struct{} // holds one token while there is something to do
}

func newHub() *hub {
	return &hub{writeTimeout: 10 * time.Second, readers: map[*reader]struct{}{}}
}

type streamLine struct {
	Type string      `json:"type"` // span or log; the last line of a stream may be end
	Span *model.Span `json:"span,omitempty"`
	Log  *model.Log  `json:"log,omitempty"`
}

func (h *hub) spans(list []*model.Span) {
	h.publish(len(list), func(i int) (string, trace.TraceID, streamLine) {
		return list[i].Service, list[i].TraceID, streamLine{Type: "span", Span: list[i]}
	})
}

func (h *hub) logs(list []*model.Log) {
	h.publish(len(list), func(i int) (string, trace.TraceID, streamLine) {
		return list[i].Service, list[i].TraceID, streamLine{Type: "log", Log: list[i]}
	})
}

func (h *hub) publish(n int, item func(int) (string, trace.TraceID, streamLine)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.readers) == 0 {
		return
	}
	for i := range n {
		service, id, line := item(i)
		var text []byte
		for r := range h.readers {
			if r.service != "" && r.service != service || r.traceID.IsValid() && r.traceID != id {
				continue
			}
			if text == nil {
				var err error
				if text, err = json.Marshal(line); err != nil {
					break // an attribute without a JSON form; the trace query says the same
				}
				text = append(text, '\n')
			}
			if !r.push(text) {
				delete(h.readers, r)
				h.dropped++
			}
		}
	}
}

func (r *reader) push(text []byte) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.slow = r.backlog.Len()+len(text) > maxBacklog; !r.slow {
		r.backlog.Write(text)
	}
	select {
	case r.wake <- struct{}{}:
	default:
	}
	return !r.slow
}

// take empties the backlog into buf.
func (r *reader) take(buf []byte) ([]byte, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	buf = append(buf[:0], r.backlog.Bytes()...)
	r.backlog.Reset()
	return buf, r.slow
}

func (h *hub) join(r *reader) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.readers) >= maxReaders {
		return false
	}
	h.readers[r] = struct{}{}
	return true
}

func (h *hub) leave(r *reader) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.readers, r)
}

func (h *hub) stats() (readers int, dropped int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.readers), h.dropped
}

// stream sends spans and logs as they arrive, one JSON object per line. The
// parameters service and trace_id narrow it down.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	rd := &reader{service: r.FormValue("service"), wake: make(chan struct{}, 1)}
	if text := r.FormValue("trace_id"); text != "" {
		id, err := model.TraceID(text)
		if err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		rd.traceID = id
	}
	if !s.hub.join(rd) {
		fail(w, http.StatusServiceUnavailable, errors.New("too many readers"))
		return
	}
	defer s.hub.leave(rd)

	ctl := http.NewResponseController(w)
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	var buf []byte
	for {
		// Nothing may arrive for hours, and a deadline that passed meanwhile
		// cannot be moved any more: the wait has none.
		if ctl.Flush() != nil || ctl.SetWriteDeadline(time.Time{}) != nil {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-rd.wake:
		}
		var slow bool
		buf, slow = rd.take(buf)
		if slow {
			buf = append(buf, `{"type":"end","reason":"the reader was too slow"}`+"\n"...)
		}
		if ctl.SetWriteDeadline(time.Now().Add(s.hub.writeTimeout)) != nil {
			return
		}
		if _, err := w.Write(buf); err != nil || slow {
			return
		}
	}
}
