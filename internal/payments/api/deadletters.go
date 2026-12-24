package api

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const deadStream = "DLQ"

type deadLetter struct {
	Seq       uint64          `json:"seq"`
	Subject   string          `json:"subject"`
	Consumer  string          `json:"consumer"`
	Reason    string          `json:"reason"`
	Attempts  int             `json:"attempts"`
	MessageID string          `json:"message_id"`
	TraceID   string          `json:"trace_id,omitempty"`
	At        time.Time       `json:"at"`
	Payload   json.RawMessage `json:"payload"` // a JSON string when the payload was not JSON
}

// dead opens the dead letter stream, or answers why it cannot.
func (s *Server) dead(w http.ResponseWriter, r *http.Request) (jetstream.Stream, bool) {
	q := s.queue.Load()
	if q == nil {
		fail(w, r, http.StatusServiceUnavailable, "queue-unavailable", "There is no connection to the queue.")
		return nil, false
	}
	stream, err := q.JS.Stream(r.Context(), deadStream)
	if err != nil {
		fail(w, r, http.StatusServiceUnavailable, "queue-unavailable", "The queue did not answer.")
		return nil, false
	}
	return stream, true
}

// listDeadLetters goes from the newest to the oldest. The cursor is the
// sequence number of the last one seen.
func (s *Server) listDeadLetters(w http.ResponseWriter, r *http.Request) {
	p, ok := readPage(w, r)
	if !ok {
		return
	}
	stream, ok := s.dead(w, r)
	if !ok {
		return
	}
	state := stream.CachedInfo().State
	seq := state.LastSeq
	if p.cursor != "" {
		before, err := strconv.ParseUint(p.cursor, 10, 64)
		if err != nil || before == 0 {
			fail(w, r, http.StatusBadRequest, "bad-query", "The cursor is not valid.")
			return
		}
		seq = min(seq, before-1)
	}
	found := []deadLetter{}
	// Replayed messages leave holes. The second limit keeps a stream full of
	// holes from holding the request.
	for looked := 0; state.Msgs > 0 && seq >= state.FirstSeq && len(found) < p.limit && looked < 1000; seq, looked = seq-1, looked+1 {
		m, err := stream.GetMsg(r.Context(), seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			fail(w, r, http.StatusServiceUnavailable, "queue-unavailable", "The queue did not answer.")
			return
		}
		found = append(found, describeDead(m))
	}
	next := ""
	if state.Msgs > 0 && seq >= state.FirstSeq {
		next = strconv.FormatUint(seq+1, 10)
	}
	answer(w, http.StatusOK, map[string]any{"dead_letters": found, "total": state.Msgs, "next_cursor": next})
}

func describeDead(m *jetstream.RawStreamMsg) deadLetter {
	attempts, _ := strconv.Atoi(m.Header.Get(natsx.HeaderDeadAttempts))
	d := deadLetter{Seq: m.Sequence, Subject: m.Header.Get(natsx.HeaderDeadSubject), Consumer: m.Header.Get(natsx.HeaderDeadConsumer),
		Reason: m.Header.Get(natsx.HeaderDeadReason), Attempts: attempts, MessageID: m.Header.Get(natsx.HeaderDeadID), At: m.Time.UTC(), Payload: m.Data}
	if sc := originalTrace(m); sc.HasTraceID() {
		d.TraceID = sc.TraceID().String()
	}
	if !jsontext.Value(m.Data).IsValid() {
		d.Payload, _ = json.Marshal(string(m.Data))
	}
	return d
}

func originalTrace(m *jetstream.RawStreamMsg) trace.SpanContext {
	ctx := otel.GetTextMapPropagator().Extract(context.Background(), propagation.HeaderCarrier(m.Header))
	return trace.SpanContextFromContext(ctx)
}

// replayDeadLetter puts the message back in its queue, in the trace it was
// born in. The consumer sees the original id.
func (s *Server) replayDeadLetter(w http.ResponseWriter, r *http.Request) {
	seq, err := strconv.ParseUint(r.PathValue("seq"), 10, 64)
	if err != nil {
		fail(w, r, http.StatusNotFound, "not-found", "There is no dead letter with this sequence.")
		return
	}
	q := s.queue.Load()
	if q == nil {
		fail(w, r, http.StatusServiceUnavailable, "queue-unavailable", "There is no connection to the queue.")
		return
	}
	subject, id, err := q.Replay(r.Context(), seq)
	switch {
	case err == nil:
		answer(w, http.StatusAccepted, map[string]any{"seq": seq, "subject": subject, "message_id": id})
	case errors.Is(err, jetstream.ErrMsgNotFound):
		fail(w, r, http.StatusNotFound, "not-found", "There is no dead letter with this sequence. It may have been replayed already.")
	case errors.Is(err, natsx.ErrNotReplayable):
		fail(w, r, http.StatusUnprocessableEntity, "not-replayable", "This message does not say where it came from.")
	default:
		slog.WarnContext(r.Context(), "dead letter not replayed", "seq", seq, "err", err)
		fail(w, r, http.StatusServiceUnavailable, "queue-unavailable", "The queue did not accept the message. Trying again is safe.")
	}
}
