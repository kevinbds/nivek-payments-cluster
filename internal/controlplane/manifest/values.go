package manifest

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

// Quantity is a Kubernetes quantity such as 64Mi, 1.5Gi or 500m.
type Quantity struct {
	milli int64
	text  string
}

var suffixes = map[string]*big.Rat{
	"m": big.NewRat(1, 1000), "": big.NewRat(1, 1),
	"k": big.NewRat(1e3, 1), "M": big.NewRat(1e6, 1), "G": big.NewRat(1e9, 1), "T": big.NewRat(1e12, 1),
	"Ki": big.NewRat(1<<10, 1), "Mi": big.NewRat(1<<20, 1), "Gi": big.NewRat(1<<30, 1), "Ti": big.NewRat(1<<40, 1),
}

// ParseQuantity rounds up to a thousandth, as Kubernetes does.
func ParseQuantity(s string) (Quantity, error) {
	digits := strings.TrimRight(s, "mkKMGTi")
	scale, ok := suffixes[s[len(digits):]]
	if !ok || digits == "" || strings.Trim(digits, "0123456789.") != "" {
		return Quantity{}, fmt.Errorf("%q is not a quantity such as 64Mi, 1.5Gi or 500m", s)
	}
	v, ok := new(big.Rat).SetString(digits)
	if !ok {
		return Quantity{}, fmt.Errorf("%q is not a number", digits)
	}
	v.Mul(v, scale).Mul(v, big.NewRat(1000, 1))
	n, rest := new(big.Int).QuoRem(v.Num(), v.Denom(), new(big.Int))
	if rest.Sign() > 0 {
		n.Add(n, big.NewInt(1))
	}
	if !n.IsInt64() {
		return Quantity{}, fmt.Errorf("%q is too large", s)
	}
	return Quantity{milli: n.Int64(), text: s}, nil
}

// Value is the quantity in whole units, rounded up.
func (q Quantity) Value() int64 { return (q.milli + 999) / 1000 }

// Milli is the quantity in thousandths.
func (q Quantity) Milli() int64 { return q.milli }

// IsZero is true when the field was not in the file.
func (q Quantity) IsZero() bool { return q.text == "" }

func (q Quantity) String() string { return q.text }

// MarshalJSON writes the text of the file.
func (q Quantity) MarshalJSON() ([]byte, error) { return json.Marshal(q.text) }

// UnmarshalJSON reads what MarshalJSON wrote.
func (q *Quantity) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil || s == "" {
		return err
	}
	v, err := ParseQuantity(s)
	*q = v
	return err
}

// FormatMemory writes bytes the way people write limits.
func FormatMemory(n int64) string {
	if n%(1<<20) == 0 {
		return strconv.FormatInt(n>>20, 10) + "Mi"
	}
	return strconv.FormatFloat(float64(n)/(1<<20), 'f', 1, 64) + "Mi"
}

// IntOrString is a number, a percentage or the name of a port.
type IntOrString struct {
	Int    int
	Str    string
	number bool
}

// Int makes a numeric value.
func Int(n int) IntOrString { return IntOrString{Int: n, number: true} }

// Str makes a text value.
func Str(s string) IntOrString { return IntOrString{Str: s} }

// IsZero is true when the field was not in the file.
func (v IntOrString) IsZero() bool { return !v.number && v.Str == "" }

// IsNumber tells 80 from "http".
func (v IntOrString) IsNumber() bool { return v.number }

func (v IntOrString) String() string {
	if v.number {
		return strconv.Itoa(v.Int)
	}
	return v.Str
}

// MarshalJSON keeps the type of the file.
func (v IntOrString) MarshalJSON() ([]byte, error) {
	if v.number {
		return json.Marshal(v.Int)
	}
	return json.Marshal(v.Str)
}

// UnmarshalJSON reads what MarshalJSON wrote.
func (v *IntOrString) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		v.number = false
		return json.Unmarshal(b, &v.Str)
	}
	v.number = true
	return json.Unmarshal(b, &v.Int)
}

// percent reads "25%".
func (v IntOrString) percent() (int, bool) {
	digits, ok := strings.CutSuffix(v.Str, "%")
	n, err := strconv.ParseInt(digits, 10, 32)
	return int(n), ok && err == nil && n >= 0
}

// Of applies a number or a percentage to a total.
func (v IntOrString) Of(total int, roundUp bool) int {
	if v.number {
		return v.Int
	}
	p, _ := v.percent()
	if roundUp {
		return (total*p + 99) / 100
	}
	return total * p / 100
}
