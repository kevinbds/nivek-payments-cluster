package api

import (
	"log/slog"
	"net/http"

	"github.com/kevinbds/nivek-payments-cluster/internal/payments/httpjson"
)

type fieldError = httpjson.FieldError

var (
	fail   = httpjson.Fail
	answer = httpjson.Answer
)

// broken answers 500 and keeps the cause in the log, where it cannot tell a
// stranger how the database looks.
func broken(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return // the client left, nobody reads the answer
	}
	slog.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	fail(w, r, http.StatusInternalServerError, "internal", "The request could not be completed. It is safe to repeat it with the same Idempotency-Key.")
}
