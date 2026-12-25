//go:build !js

package writer

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

// A pod that can never work ends with the reason, instead of being alive and
// not ready for ever.
func TestWrongEndpoint(t *testing.T) {
	t.Setenv("LISTEN_HOST", fmt.Sprintf("127.%d.%d.1", 1+rand.IntN(250), rand.IntN(250)))
	t.Setenv("S3_ENDPOINT", "object-store:8080")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := Run(ctx, nil); ctx.Err() != nil || err == nil || !strings.Contains(err.Error(), "S3_ENDPOINT") {
		t.Fatalf("%v, %v", err, ctx.Err())
	}
}
