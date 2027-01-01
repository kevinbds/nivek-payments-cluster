package platform

import (
	"math/rand/v2"
	"time"
)

// Jitter returns a random pause shorter than limit, for who lost a race and
// tries again. Only internal/multiverse replaces it, with one that depends on
// the seed of a universe.
var Jitter = rand.N[time.Duration]
