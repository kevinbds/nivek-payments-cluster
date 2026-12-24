package payments

import (
	"context"
	"errors"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
)

// Serve runs the work of a pod next to its probes, and stops both when either
// one ends.
func Serve(ctx context.Context, work, ready func(context.Context) error) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		defer stop()
		err := work(ctx)
		if ctx.Err() != nil {
			err = nil // told to stop, whatever it says about it
		}
		done <- err
	}()
	err := service.ServeHTTP(ctx, platform.PortHTTP, nil, ready)
	stop()
	return errors.Join(err, <-done)
}
