package api

import (
	"regexp"
	"slices"

	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
)

// maxAmount keeps sums over millions of payments far away from the limit of
// a bigint.
const maxAmount = 1_000_000_000_000

var (
	idPattern      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	keyPattern     = regexp.MustCompile(`^[\x21-\x7e]{1,200}$`)
	currencyFormat = regexp.MustCompile(`^[A-Z]{3}$`)
	countryFormat  = regexp.MustCompile(`^[A-Z]{2}$`)
	methods        = []string{"card", "pix", "boleto"}
)

// validate returns every problem at once, so a client fixes them in one go.
func validate(p payments.Request) (errs []fieldError) {
	check := func(ok bool, field, detail string) {
		if !ok {
			errs = append(errs, fieldError{Field: field, Detail: detail})
		}
	}
	const id = "must have 1 to 64 letters, digits, dots, dashes or underscores"
	check(idPattern.MatchString(p.MerchantID), "merchant_id", id)
	check(idPattern.MatchString(p.CustomerID), "customer_id", id)
	check(idPattern.MatchString(p.DeviceID), "device_id", id)
	check(p.Amount > 0 && p.Amount <= maxAmount, "amount", "must be a whole number of minor units between 1 and 1000000000000")
	check(currencyFormat.MatchString(p.Currency), "currency", "must be an ISO 4217 code such as BRL")
	check(countryFormat.MatchString(p.Country), "country", "must be an ISO 3166 code such as BR")
	check(slices.Contains(methods, p.Method), "method", "must be card, pix or boleto")
	return errs
}
