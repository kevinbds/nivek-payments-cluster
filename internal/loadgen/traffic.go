package loadgen

import (
	"fmt"
	"math"
	"math/rand/v2"

	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
)

// traffic invents payments that look like the ones of a real platform: a few
// merchants sell most, amounts spread around what each merchant sells,
// customers have a home and a phone, come back a few dozen times and leave.
//
// A share of the payments belongs to fraud episodes. The three patterns are
// the textbook ones, and the fraud model should find them:
//
//   - card testing: one device tries tiny amounts with many customers;
//   - account takeover: a known customer pays a lot from a new device in
//     another country;
//   - velocity: the same customer and device repeat a payment again and again.
//
// The same seed and settings give the same payments.
type traffic struct {
	rng    *rand.Rand
	seed   uint64
	zipf   *rand.Zipf
	load   Load
	oldest uint64 // first customer still active
	fraud  []payments.Request
}

// visits is how many payments a customer makes on average before leaving, so
// wallets do not all run dry during a long run.
const visits = 40

func newTraffic(seed uint64, load Load) *traffic {
	rng := rand.New(rand.NewPCG(seed, 1))
	return &traffic{rng: rng, seed: seed, load: load, zipf: rand.NewZipf(rng, 1.3, 4, uint64(load.Merchants-1))}
}

type merchant struct {
	id     string
	median float64 // typical amount, in minor units
}

func (t *traffic) merchant(i uint64) merchant {
	own := rand.New(rand.NewPCG(t.seed, 1<<32+i))
	return merchant{fmt.Sprintf("shop-%03d", i), 1500 * math.Exp(own.NormFloat64()*0.9)}
}

type customer struct {
	id, country, device string
}

var countries = []string{"BR", "BR", "BR", "BR", "BR", "BR", "BR", "BR", "PT", "AR", "US"}

func (t *traffic) customer(i uint64) customer {
	own := rand.New(rand.NewPCG(t.seed, 2<<32+i))
	id := fmt.Sprintf("%05x-%06d", t.seed&0xfffff, i)
	return customer{"cust-" + id, countries[own.IntN(len(countries))], "phone-" + id}
}

func (t *traffic) someone() customer {
	return t.customer(t.oldest + t.rng.Uint64N(uint64(t.load.Customers)))
}

func (t *traffic) amount(m merchant, times float64) int64 {
	return max(100, int64(m.median*times*math.Exp(t.rng.NormFloat64()*0.5)))
}

// next returns one payment.
func (t *traffic) next() payments.Request {
	if t.rng.Float64() < t.load.Fraud {
		if len(t.fraud) == 0 {
			t.fraud = t.episode()
		}
		p := t.fraud[0]
		t.fraud = t.fraud[1:]
		return p
	}
	if t.rng.IntN(visits) == 0 {
		t.oldest++
	}
	c, m := t.someone(), t.merchant(t.zipf.Uint64())
	method := "card"
	if c.country == "BR" {
		method = []string{"pix", "pix", "pix", "pix", "card", "card", "card", "card", "boleto"}[t.rng.IntN(9)]
	}
	return payments.Request{MerchantID: m.id, CustomerID: c.id, Amount: t.amount(m, 1), Currency: "BRL", Method: method, Country: c.country, DeviceID: c.device}
}

func (t *traffic) episode() (all []payments.Request) {
	c, m := t.someone(), t.merchant(t.zipf.Uint64())
	device := fmt.Sprintf("dev-%08x", t.rng.Uint32())
	abroad := []string{"RU", "NG", "VN", "RO"}[t.rng.IntN(4)]
	switch t.rng.IntN(3) {
	case 0:
		for range 10 + t.rng.IntN(20) {
			all = append(all, payments.Request{MerchantID: m.id, CustomerID: t.someone().id, Amount: 100 + t.rng.Int64N(400),
				Currency: "BRL", Method: "card", Country: abroad, DeviceID: device})
		}
	case 1:
		for range 2 + t.rng.IntN(3) {
			all = append(all, payments.Request{MerchantID: m.id, CustomerID: c.id, Amount: t.amount(m, 12),
				Currency: "BRL", Method: "card", Country: abroad, DeviceID: device})
		}
	default:
		amount := t.amount(m, 2)
		for range 6 + t.rng.IntN(10) {
			all = append(all, payments.Request{MerchantID: m.id, CustomerID: c.id, Amount: amount,
				Currency: "BRL", Method: "card", Country: c.country, DeviceID: c.device})
		}
	}
	return all
}
