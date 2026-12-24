//go:build js && wasm

package platform

import (
	"context"
	"syscall/js"
)

// StopContext ends when the kernel asks the pod to stop. There are no signals
// in a browser: the runtime calls globalThis.onpodstop instead.
func StopContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	js.Global().Set("onpodstop", js.FuncOf(func(js.Value, []js.Value) any {
		cancel()
		return nil
	}))
	return ctx, cancel
}
