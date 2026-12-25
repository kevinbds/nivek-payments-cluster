package platform_test

import (
	"math"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

func TestSettings(t *testing.T) {
	number := func() (any, error) { return platform.EnvInt("X", 5, 1, 10) }
	open := func() (any, error) { return platform.EnvInt("X", 5, 1, math.MaxInt) }
	wait := func() (any, error) { return platform.EnvDuration("X", time.Minute, time.Second) }
	on := func() (any, error) { return platform.EnvBool("X"), nil }
	for _, c := range []struct {
		value string
		read  func() (any, error)
		want  any
		err   string
	}{
		{"", number, 5, ""},
		{"10", number, 10, ""},
		{"11", number, 0, `X="11": choose a whole number from 1 to 10`},
		{"0", open, 0, `X="0": choose a whole number, 1 or more`},
		{"ten", open, 0, `X="ten": choose a whole number, 1 or more`},
		{"", wait, time.Minute, ""},
		{"1s", wait, time.Second, ""},
		{"10", wait, time.Duration(0), `X="10": choose a duration such as 10s, at least 1s`},
		{"-5s", wait, time.Duration(0), `X="-5s": choose a duration such as 10s, at least 1s`},
		{"", on, false, ""},
		{"1", on, true, ""},
		{"TRUE", on, true, ""},
		{"false", on, false, ""},
		{"sim", on, false, ""},
	} {
		t.Setenv("X", c.value)
		got, err := c.read()
		text := ""
		if err != nil {
			text = err.Error()
		}
		if got != c.want || text != c.err {
			t.Errorf("%q: got %v and %q, want %v and %q", c.value, got, text, c.want, c.err)
		}
	}
}
