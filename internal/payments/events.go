package payments

import "time"

// Subjects of the queue, as in docs/contracts.md.
const (
	SubjectRequested = "payments.requested"
	SubjectScored    = "payments.scored"
	SubjectApproved  = "payments.approved"
	SubjectDeclined  = "payments.declined"
	SubjectSettled   = "payments.settled"
	SubjectFailed    = "payments.failed"

	SubjectLedgerPosted   = "ledger.posted"
	SubjectLedgerRejected = "ledger.rejected"
)

// RequestedEvent asks the fraud model for a score (PaymentRequested).
type RequestedEvent struct {
	PaymentID string `json:"payment_id"`
	Request
	CreatedAt time.Time `json:"created_at"`
}

// ScoredEvent is the answer of the model (PaymentScored).
type ScoredEvent struct {
	PaymentID string   `json:"payment_id"`
	Score     float64  `json:"score"`
	Decision  string   `json:"decision"` // approve or decline
	Reasons   []string `json:"reasons"`
	Model     string   `json:"model"`
}

// DecidedEvent tells that a payment reached a status (PaymentDecided).
type DecidedEvent struct {
	PaymentID  string `json:"payment_id"`
	MerchantID string `json:"merchant_id"`
	CustomerID string `json:"customer_id"`
	Amount     int64  `json:"amount"`
	Currency   string `json:"currency"`
	Status     Status `json:"status"`
	Reason     string `json:"reason,omitempty"`
}

// LedgerEvent is the answer of the ledger (LedgerResult).
type LedgerEvent struct {
	PaymentID  string `json:"payment_id"`
	TransferID string `json:"transfer_id,omitempty"`
	Status     string `json:"status"` // posted or rejected
	Reason     string `json:"reason,omitempty"`
}

// Decided builds the event about the current status of p.
func Decided(p Payment) DecidedEvent {
	return DecidedEvent{PaymentID: p.ID, MerchantID: p.MerchantID, CustomerID: p.CustomerID,
		Amount: p.Amount, Currency: p.Currency, Status: p.Status, Reason: p.Reason}
}
