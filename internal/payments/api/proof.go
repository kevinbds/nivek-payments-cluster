package api

import (
	"errors"
	"net/http"
	"uuid"

	"github.com/jackc/pgx/v5"
)

type proof struct {
	PaymentID     string `json:"payment_id"`
	Transfers     int64  `json:"transfers"`
	Entries       int64  `json:"entries"`
	Debits        int64  `json:"debits"`
	Credits       int64  `json:"credits"`
	AccountsMatch bool   `json:"accounts_match"`
}

// A receipt must not depend on the cached audit or include another payment
// that happens to move the same amount. The outer joins keep the zero case.
// Fees can be zero. A sale with a 100% fee has no merchant leg, so it cannot
// be evidence that the merchant received money.
const proofQuery = `
select count(distinct t.id), count(e.id),
  coalesce(sum(-e.amount) filter (where e.amount < 0), 0)::bigint,
  coalesce(sum(e.amount) filter (where e.amount > 0), 0)::bigint,
  count(distinct t.id) = 1 and
  count(*) filter (where a.kind = 'customer' and a.owner = p.customer_id and e.amount = -p.amount) = 1 and
  count(*) filter (where a.kind = 'merchant' and a.owner = p.merchant_id and e.amount > 0) = 1 and
  count(*) filter (where a.kind = 'fees' and a.owner = 'platform' and e.amount > 0) = count(e.id) - 2 and
  bool_and(a.currency = p.currency and t.currency = p.currency)
from payments.payments p
left join ledger.transfers t on t.payment_id = p.id and t.status = 'posted' and t.kind = 'payment'
left join ledger.entries e on e.transfer_id = t.id
left join ledger.accounts a on a.id = e.account_id
where p.id = $1 group by p.id`

func (s *Server) paymentProof(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		fail(w, r, http.StatusNotFound, "not-found", "There is no payment with this id.")
		return
	}
	p := proof{PaymentID: id.String()}
	err = s.pool.QueryRow(r.Context(), proofQuery, p.PaymentID).Scan(&p.Transfers, &p.Entries, &p.Debits, &p.Credits, &p.AccountsMatch)
	if errors.Is(err, pgx.ErrNoRows) {
		fail(w, r, http.StatusNotFound, "not-found", "There is no payment with this id.")
		return
	}
	if err != nil {
		broken(w, r, err)
		return
	}
	answer(w, http.StatusOK, p)
}
