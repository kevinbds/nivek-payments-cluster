package natsx

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Headers of a dead letter.
const (
	HeaderDeadID       = "X-Dead-Id" // the id the message was published with
	HeaderDeadSubject  = "X-Dead-Subject"
	HeaderDeadConsumer = "X-Dead-Consumer"
	HeaderDeadReason   = "X-Dead-Reason"
	HeaderDeadAttempts = "X-Dead-Attempts"
)

// ErrNotReplayable is for a dead letter that does not say where it came from.
var ErrNotReplayable = errors.New("the dead letter has no original subject")

// messageID survives replays, which need an id of their own to get past the
// deduplication of the broker.
func messageID(h nats.Header) string {
	if id := h.Get(HeaderDeadID); id != "" {
		return id
	}
	return h.Get(jetstream.MsgIDHeader)
}

// Bury copies a message to dlq.<consumer>.<subject>, with the reason, and
// returns after the broker confirmed it. The original stays where it is: only
// then may the caller TERM it, or move past it when it reads without acks.
// Consume does all of this by itself. The message is counted here, as dead.
func (c *Client) Bury(ctx context.Context, consumer string, m jetstream.Msg, cause error) error {
	meta, err := m.Metadata()
	if err != nil {
		return err
	}
	msg := &nats.Msg{Subject: m.Subject(), Data: m.Data(), Header: original(m.Headers())}
	// The sequence is unique, while the same message may die again after a replay.
	msg.Header.Set(jetstream.MsgIDHeader, fmt.Sprintf("%s:%s:%d", consumer, meta.Stream, meta.Sequence.Stream))
	msg.Header.Set(HeaderDeadID, messageID(m.Headers()))
	msg.Header.Set(HeaderDeadSubject, m.Subject())
	return c.bury(ctx, consumer, msg, meta.NumDelivered, cause)
}

// Discard writes the dead letter of a message that its producer cannot send.
// Nobody can replay it, because it does not have the original subject.
func (c *Client) Discard(ctx context.Context, producer string, msg *nats.Msg, cause error) error {
	msg.Header.Set(HeaderDeadID, msg.Header.Get(jetstream.MsgIDHeader))
	return c.bury(ctx, producer, msg, 1, cause)
}

func (c *Client) bury(ctx context.Context, consumer string, msg *nats.Msg, attempts uint64, cause error) error {
	subject := msg.Subject
	msg.Subject = "dlq." + consumer + "." + subject
	msg.Header.Set(HeaderDeadConsumer, consumer)
	msg.Header.Set(HeaderDeadReason, short(cause.Error()))
	msg.Header.Set(HeaderDeadAttempts, strconv.FormatUint(attempts, 10))
	ack, err := c.JS.PublishMsg(ctx, msg)
	// Whoever starts again after a crash may bury the same message again. When
	// the answer got lost, the next try finds a duplicate, so this one counts: the
	// alert may see a message twice, but must not miss one.
	if err == nil && !ack.Duplicate || errors.Is(err, context.DeadlineExceeded) {
		c.handled.Add(ctx, 1, labels(consumer, subject, "dead"))
	}
	return err
}

// Replay publishes a dead letter on its original subject and removes it. When
// the pod dies in between, a second call finishes the job without a second
// message: the id depends only on the sequence. It returns
// jetstream.ErrMsgNotFound when there is no such dead letter.
func (c *Client) Replay(ctx context.Context, seq uint64) (subject, id string, err error) {
	dlq, err := c.JS.Stream(ctx, "DLQ")
	if err != nil {
		return "", "", err
	}
	m, err := dlq.GetMsg(ctx, seq)
	if err != nil {
		return "", "", err
	}
	subject, id = m.Header.Get(HeaderDeadSubject), "replay:"+strconv.FormatUint(seq, 10)
	if subject == "" {
		return "", "", ErrNotReplayable
	}
	msg := &nats.Msg{Subject: subject, Data: m.Data, Header: original(m.Header)}
	msg.Header.Set(jetstream.MsgIDHeader, id)
	if dead := m.Header.Get(HeaderDeadID); dead != "" {
		msg.Header.Set(HeaderDeadID, dead)
	}
	// The message keeps the trace it was born in.
	if _, err := c.JS.PublishMsg(ctx, msg); err != nil {
		return "", "", err
	}
	if err := dlq.DeleteMsg(ctx, seq); err != nil && !errors.Is(err, jetstream.ErrMsgNotFound) {
		return "", "", err
	}
	return subject, id, nil
}

// original drops what belongs to one trip: Nats-* headers are orders to the
// broker, and X-Dead-* describe an earlier death.
func original(h nats.Header) nats.Header {
	kept := nats.Header{}
	for k, v := range h {
		if !strings.HasPrefix(k, "Nats-") && !strings.HasPrefix(k, "X-Dead-") {
			kept[k] = v
		}
	}
	return kept
}

// short fits a reason in a header, which holds one line.
func short(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	return strings.ToValidUTF8(s[:min(len(s), 1024)], "")
}
