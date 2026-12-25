package platform

import (
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"time"
)

// EnvInt returns a whole number from low to high, or the fallback when the
// variable is empty. Without an upper limit, high is math.MaxInt.
func EnvInt(key string, fallback, low, high int) (int, error) {
	text := os.Getenv(key)
	if text == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(text)
	switch {
	case err == nil && low <= n && n <= high:
		return n, nil
	case high == math.MaxInt:
		return 0, fmt.Errorf("%s=%q: choose a whole number, %d or more", key, text, low)
	default:
		return 0, fmt.Errorf("%s=%q: choose a whole number from %d to %d", key, text, low, high)
	}
}

// EnvDuration returns a duration of at least low, or the fallback when the
// variable is empty.
func EnvDuration(key string, fallback, low time.Duration) (time.Duration, error) {
	text := os.Getenv(key)
	if text == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(text)
	if err != nil || d < low {
		return 0, fmt.Errorf("%s=%q: choose a duration such as 10s, at least %v", key, text, low)
	}
	return d, nil
}

// EnvBool says whether a switch is on. It is off when the variable is empty,
// and also, with a warning, when it says neither yes nor no.
func EnvBool(key string) bool {
	text := os.Getenv(key)
	on, err := strconv.ParseBool(text)
	if err != nil && text != "" {
		slog.Warn("a switch is neither true nor false, it stays off", "name", key, "value", text)
	}
	return on
}
