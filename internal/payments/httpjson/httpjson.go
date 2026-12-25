// Package httpjson reads strict JSON and writes JSON and problem answers
// (RFC 9457).
package httpjson

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// FieldError is what is wrong with one field.
type FieldError struct {
	Field  string `json:"field"`
	Detail string `json:"detail"`
}

type problem struct {
	Type     string       `json:"type"`
	Title    string       `json:"title"`
	Status   int          `json:"status"`
	Detail   string       `json:"detail,omitempty"`
	Instance string       `json:"instance,omitempty"`
	Errors   []FieldError `json:"errors,omitempty"`
}

// Fail answers with a problem. The kind identifies it for programs, the
// detail explains it to people.
func Fail(w http.ResponseWriter, r *http.Request, status int, kind, detail string, fields ...FieldError) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	// The path may have bytes that are not UTF-8, which JSON cannot hold.
	_ = json.MarshalWrite(w, problem{Type: "urn:payments-cluster:problem:" + kind, Title: http.StatusText(status), Status: status,
		Detail: detail, Instance: r.URL.Path, Errors: fields}, jsontext.AllowInvalidUTF8(true))
}

// Answer writes v as JSON.
func Answer(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, v)
}

// Unmarshal decodes exactly one JSON value: no unknown, repeated or
// differently cased names, no fractions where an integer goes, nothing after
// it.
func Unmarshal(body io.Reader, v any) error {
	return json.UnmarshalRead(body, v, json.RejectUnknownMembers(true))
}

// bodyTime is how long a client may take to send the body of a request.
var bodyTime = 10 * time.Second

// Decode reads the body of a request into v. When it cannot, it answers and
// returns false.
func Decode(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	// net/http lifts the deadline when it reaches the end of the body.
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(bodyTime))
	err := Unmarshal(http.MaxBytesReader(w, r.Body, limit), v)
	if err == nil {
		return true
	}
	var big *http.MaxBytesError
	if errors.As(err, &big) {
		Fail(w, r, http.StatusRequestEntityTooLarge, "too-large", "The body is larger than the limit of this route.")
	} else if errors.Is(err, os.ErrDeadlineExceeded) {
		Fail(w, r, http.StatusRequestTimeout, "slow-body", "The body did not arrive in time.")
	} else {
		Fail(w, r, http.StatusBadRequest, "malformed-json", "The body is not the JSON this route expects.", Explain(err))
	}
	return false
}

// Explain finds the field that a decoding error is about.
func Explain(err error) FieldError {
	var semantic *json.SemanticError
	if errors.As(err, &semantic) {
		detail := "has the wrong type"
		if semantic.Err != nil {
			detail = semantic.Err.Error()
		}
		return FieldError{strings.TrimPrefix(string(semantic.JSONPointer), "/"), detail}
	}
	var syntax *jsontext.SyntacticError
	if errors.As(err, &syntax) && syntax.Err != nil {
		return FieldError{strings.TrimPrefix(string(syntax.JSONPointer), "/"), syntax.Err.Error()}
	}
	return FieldError{"", "is not valid JSON"}
}

// Problems gives the 404 and 405 answers of a mux the same format as every
// other error.
func Problems(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		probe := statusOnly{header: w.Header(), status: http.StatusOK}
		mux.ServeHTTP(&probe, r)
		Fail(w, r, probe.status, "no-such-route", r.Method+" "+r.URL.Path+" does not exist.")
	})
}

type statusOnly struct {
	header http.Header
	status int
}

func (s *statusOnly) Header() http.Header         { return s.header }
func (s *statusOnly) Write(b []byte) (int, error) { return len(b), nil }
func (s *statusOnly) WriteHeader(status int)      { s.status = status }
