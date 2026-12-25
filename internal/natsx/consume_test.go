//go:build !js

package natsx

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// blinking is a consumer whose broker is away now and then, and otherwise
// answers that nothing waits.
type blinking struct {
	jetstream.Consumer
	pulls int
	end   func()
}

func (b *blinking) Next(...jetstream.FetchOpt) (jetstream.Msg, error) {
	if b.pulls++; b.pulls == 40 {
		b.end()
	}
	if b.pulls%2 == 0 {
		return nil, nats.ErrTimeout
	}
	return nil, nats.ErrNoResponders
}

func TestBlipsHoursApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		if err := (worker{Client: &Client{}, cons: &blinking{end: cancel}}).run(ctx); err != nil {
			t.Fatal(err)
		}
	})
}
