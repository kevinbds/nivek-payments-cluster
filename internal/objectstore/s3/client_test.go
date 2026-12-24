package s3

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// Losing a race is a normal day for a conditional write. In the traces, and in
// the service graph made from them, only real failures may look like one.
func TestExpectedAnswersAreNotErrors(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	before := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	t.Cleanup(func() { otel.SetTracerProvider(before) })
	status := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
	defer srv.Close()
	c := &Client{Endpoint: srv.URL, HTTP: &http.Client{Transport: Transport(http.DefaultTransport)}}

	get := func() error { _, _, err := c.Get(t.Context(), "b", "k"); return err }
	head := func() error { _, err := c.Head(t.Context(), "b", "k"); return err }
	put := func(cond Condition) func() error {
		return func() error { _, err := c.Put(t.Context(), "b", "k", nil, cond); return err }
	}
	for name, x := range map[string]struct {
		status int
		call   func() error
		want   error
		span   codes.Code
	}{
		"object that is not there":         {404, get, ErrNotFound, codes.Ok},
		"head of one that is not there":    {404, head, ErrNotFound, codes.Ok},
		"pointer that somebody else moved": {412, put(Condition{ETag: "x"}), ErrPrecondition, codes.Ok},
		"table that somebody else created": {412, put(Condition{Absent: true}), ErrPrecondition, codes.Ok},
		"two writes at the same time":      {409, put(Condition{ETag: "x"}), ErrPrecondition, codes.Ok},
		"bucket that is not there":         {404, put(Condition{}), ErrNotFound, codes.Error},
		"condition nobody asked for":       {412, put(Condition{}), ErrPrecondition, codes.Error},
		"wrong credentials":                {403, get, nil, codes.Error},
		"broken store":                     {500, put(Condition{ETag: "x"}), nil, codes.Error},
		"success":                          {200, put(Condition{ETag: "x"}), nil, codes.Unset},
	} {
		status = x.status
		seen := len(spans.Ended())
		if err := x.call(); x.want != nil && !errors.Is(err, x.want) {
			t.Errorf("%s: %v", name, err)
		}
		ended := spans.Ended()[seen:]
		if len(ended) == 0 {
			t.Errorf("%s: no span", name)
		}
		for _, s := range ended {
			if s.Status().Code != x.span {
				t.Errorf("%s: the span is %v, want %v", name, s.Status().Code, x.span)
			}
		}
	}
}

func TestWait(t *testing.T) {
	answers := []int{503, 502, 403} // a store that is not ours may refuse the route
	var asked int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(answers[min(asked, len(answers)-1)])
		asked++
	}))
	c := &Client{Endpoint: srv.URL}
	if err := c.Wait(t.Context()); err != nil || asked != len(answers) {
		t.Errorf("%v after %d requests", err, asked)
	}
	srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if err := c.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("nobody is there: %v", err)
	}
}
