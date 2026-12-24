package platform

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// WaitFor repeats f until it works, for dependencies that may still be
// starting. It says why it waits, and gives up at once when final reports that
// no retry can help.
func WaitFor(ctx context.Context, what string, final func(error) bool, f func() error) error {
	var said string
	var last time.Time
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
		// Some messages carry a port that changes every time.
		if since := time.Since(last); since > 30*time.Second || (err.Error() != said && since > 2*time.Second) {
			slog.WarnContext(ctx, "waiting for "+what, "err", err)
			said, last = err.Error(), time.Now()
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-time.After(wait):
		}
	}
}
