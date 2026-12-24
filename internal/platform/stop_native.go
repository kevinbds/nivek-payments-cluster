//go:build !js

package platform

import (
	"context"
	"os/signal"
	"syscall"
)

// StopContext ends when the pod is asked to stop: SIGTERM or Ctrl+C.
func StopContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
}
