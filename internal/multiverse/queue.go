package multiverse

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// This file is the double of JetStream, with the rules of natsx.Streams that
// the services rely on: a work queue keeps a message until its consumer acks it, one
// without an answer comes back after AckWait, and an id seen in the last two
// minutes is not stored again. The code that consumes, acks and gives up is
// natsx itself.

type queue struct {
	w        *world
	last     uint64
	messages []*queued
	ids      map[string]time.Time
}

type queued struct {
	*nats.Msg
	stream    string
	sequence  uint64
	stored    time.Time
	delivered uint64
	due       time.Time // comes back then, unless somebody answers
}

// stream returns the configuration of the stream that takes a subject.
func stream(subject string) jetstream.StreamConfig {
	i := slices.IndexFunc(natsx.Streams, func(s jetstream.StreamConfig) bool {
		return slices.ContainsFunc(s.Subjects, func(p string) bool {
			prefix, all := strings.CutSuffix(p, ">")
			return p == subject || all && strings.HasPrefix(subject, prefix)
		})
	})
	if i < 0 {
		panic("no stream takes " + subject)
	}
	return natsx.Streams[i]
}

// due calls soon with every time at which a message comes back.
func (q *queue) due(soon func(time.Time)) {
	for _, m := range q.messages {
		soon(m.due)
	}
}

// next is the message that a consumer would get now.
func (q *queue) next(subjects []string) *queued {
	now := time.Now()
	var fresh *queued
	for _, m := range q.messages {
		switch {
		case !slices.Contains(subjects, m.Subject):
		case m.delivered > 0 && !now.Before(m.due):
			return m // the ones that come back go first
		case m.delivered == 0 && fresh == nil:
			fresh = m
		}
	}
	return fresh
}

// payment is the short name of the payment that a message is about.
func (w *world) payment(data []byte) string {
	var body struct {
		ID string `json:"payment_id"`
	}
	_ = json.Unmarshal(data, &body)
	w.db.mu.Lock()
	defer w.db.mu.Unlock()
	return w.db.names[body.ID]
}

func (w *world) about(kind, verb string, m *nats.Msg) act {
	a := act{kind: kind, subject: m.Subject, payment: w.payment(m.Data)}
	a.what = verb + " " + m.Subject + " of " + a.payment
	if w.Record {
		a.stack = here()
	}
	return a
}

// client is the connection of one pod. What natsx does not use is nil and panics.
type client struct {
	jetstream.JetStream
	w   *world
	pod *pod
}

func (c *client) PublishMsg(ctx context.Context, m *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	got := c.w.enter(c.pod, c.w.about(stepPublish, "publish", m), nil, ctx.Done())
	if got == die {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, nats.ErrConnectionClosed
	}
	ack := c.w.queue.store(m)
	if got == lost {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.pod.ctx.Done():
			return nil, nats.ErrConnectionClosed
		}
	}
	return ack, nil
}

func (q *queue) store(m *nats.Msg) *jetstream.PubAck {
	s, id := stream(m.Subject), m.Header.Get(jetstream.MsgIDHeader)
	q.last++
	ack := &jetstream.PubAck{Stream: s.Name, Sequence: q.last}
	if when, seen := q.ids[id]; seen && time.Since(when) < s.Duplicates {
		ack.Duplicate = true
		return ack
	}
	q.ids[id] = time.Now()
	if s.Retention == jetstream.WorkQueuePolicy { // nobody here reads the others
		q.messages = append(q.messages, &queued{Msg: m, stream: s.Name, sequence: q.last, stored: time.Now()})
	}
	if subject, dead := strings.CutPrefix(m.Subject, "dlq."); dead {
		q.w.fact(Fact{Kind: factDead, Payment: q.w.payment(m.Data), Text: subject})
	}
	return ack
}

func (c *client) Consumer(context.Context, string, string) (jetstream.Consumer, error) {
	return nil, jetstream.ErrConsumerNotFound
}

func (c *client) CreateOrUpdateConsumer(_ context.Context, _ string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	return &consumer{client: c, config: cfg}, nil
}

// Stream answers what the invariants ask: how many messages wait, and since which.
func (c *client) Stream(_ context.Context, name string) (jetstream.Stream, error) {
	info := jetstream.StreamInfo{State: jetstream.StreamState{LastSeq: c.w.queue.last, FirstSeq: c.w.queue.last + 1}}
	for _, m := range c.w.queue.messages {
		if m.stream == name {
			info.State.FirstSeq = min(info.State.FirstSeq, m.sequence)
			info.State.Msgs++
		}
	}
	return &streamInfo{info: info}, nil
}

type streamInfo struct {
	jetstream.Stream
	info jetstream.StreamInfo
}

func (s *streamInfo) CachedInfo() *jetstream.StreamInfo { return &s.info }

type consumer struct {
	jetstream.Consumer
	*client
	config jetstream.ConsumerConfig
}

func (c *consumer) Next(...jetstream.FetchOpt) (jetstream.Msg, error) {
	subjects := c.config.FilterSubjects
	a := act{kind: stepPull, what: "receive " + strings.Join(subjects, " or "), subject: subjects[0]}
	if c.w.enter(c.pod, a, func() bool { return c.w.queue.next(subjects) != nil }, c.pod.ctx.Done()) == die {
		return nil, nats.ErrConnectionClosed
	}
	m := c.w.queue.next(subjects)
	m.delivered++
	m.due = time.Now().Add(c.config.AckWait)
	c.w.fact(Fact{Kind: factDelivery, Payment: c.w.payment(m.Data), Text: m.Subject, Amount: int64(m.delivered)})
	return &delivery{client: c.client, m: m, count: m.delivered}, nil
}

type delivery struct {
	jetstream.Msg
	*client
	m     *queued
	count uint64
}

func (d *delivery) Data() []byte         { return d.m.Data }
func (d *delivery) Headers() nats.Header { return d.m.Header }
func (d *delivery) Subject() string      { return d.m.Subject }
func (d *delivery) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{Stream: d.m.stream, Sequence: jetstream.SequencePair{Stream: d.m.sequence}, NumDelivered: d.count, Timestamp: d.m.stored}, nil
}

func (d *delivery) Ack() error                  { return d.answer("ack", d.remove) }
func (d *delivery) TermWithReason(string) error { return d.answer("term", d.remove) }
func (d *delivery) NakWithDelay(wait time.Duration) error {
	return d.answer("nak", func() { d.m.due = time.Now().Add(wait) })
}

// answer tells the broker about a message. As in NATS, nobody knows whether it arrived.
func (d *delivery) answer(verb string, f func()) error {
	switch d.w.enter(d.pod, d.w.about(stepAck, verb, d.m.Msg), nil, nil) {
	case die:
		return nats.ErrConnectionClosed
	case pass:
		f()
	}
	return nil
}

func (d *delivery) remove() {
	q := d.w.queue
	q.messages = slices.DeleteFunc(q.messages, func(m *queued) bool { return m == d.m })
}
