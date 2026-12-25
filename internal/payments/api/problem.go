package api

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments/httpjson"
)

type fieldError = httpjson.FieldError

var (
	fail   = httpjson.Fail
	answer = httpjson.Answer
)

// clientLeft is the status that nginx made usual for it. Nobody reads the
// answer, but the metrics and the trace would say 200 without one.
const clientLeft = 499

// badText is what Postgres calls a NUL or invalid UTF-8. Only a client can
// send it here, in a filter, a cursor or a path.
const badText = "22021"

// broken answers 500 and keeps the cause in the log, where it cannot tell a
// stranger how the database looks.
func broken(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		slog.WarnContext(r.Context(), "the client left before the answer", "method", r.Method, "path", r.URL.Path, "err", err)
		w.WriteHeader(clientLeft)
		return
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == badText {
		fail(w, r, http.StatusBadRequest, "bad-query", "The URL has a NUL, or text that is not UTF-8.")
		return
	}
	slog.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	fail(w, r, http.StatusInternalServerError, "internal", "The request could not be completed. It is safe to repeat it with the same Idempotency-Key.")
}
