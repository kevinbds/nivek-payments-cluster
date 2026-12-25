package platform

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// Warning is a line in the log about something that keeps failing. It comes
// when the error changes and then every 30 seconds.
type Warning struct {
	mu   sync.Mutex
	said string
	last time.Time
}

// Say logs err, unless it was logged a moment ago.
func (w *Warning) Say(ctx context.Context, msg string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Some messages carry a port that changes every time.
	if since := time.Since(w.last); since > 30*time.Second || (err.Error() != w.said && since > 2*time.Second) {
		slog.WarnContext(ctx, msg, "err", err)
		w.said, w.last = err.Error(), time.Now()
	}
}

// WaitFor repeats f until it works, for dependencies that may still be
// starting. It says why it waits, and gives up at once when final reports that
// no retry can help.
func WaitFor(ctx context.Context, what string, final func(error) bool, f func() error) error {
	var warning Warning
	for wait := 50 * time.Millisecond; ; wait = min(wait*2, 2*time.Second) {
		err := f()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), err)
		}
		if final(err) {
			return err
		}
		warning.Say(ctx, "waiting for "+what, err)
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-time.After(wait):
		}
	}
}
