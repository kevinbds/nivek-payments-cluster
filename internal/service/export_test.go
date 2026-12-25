package service

import (
	"testing"
	"time"
)

// Limits replaces the limits of ServeHTTP until the test ends.
func Limits(t testing.TB, i, g time.Duration) {
	before := [2]time.Duration{idle, grace}
	idle, grace = i, g
	t.Cleanup(func() { idle, grace = before[0], before[1] })
}
