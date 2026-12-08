// Package resilience holds retry, backoff and circuit-breaker primitives.
package resilience

import (
	"math"
	"math/rand/v2"
	"time"
)

// Backoff computes exponential backoff with "full jitter"
// (sleep = rand(0, min(cap, base*2^attempt))). Full jitter spreads retries of
// many workers that failed at the same instant, avoiding a thundering herd
// against a vendor that is just recovering.
type Backoff struct {
	Base time.Duration
	Cap  time.Duration
	// Rand returns a float in [0,1); nil uses math/rand/v2.
	Rand func() float64
}

// Ceiling is the upper bound of the jitter window for attempt (0-based).
func (b Backoff) Ceiling(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	c := float64(b.Base) * math.Pow(2, float64(attempt))
	if c > float64(b.Cap) || math.IsInf(c, 0) {
		c = float64(b.Cap)
	}
	return time.Duration(c)
}

// Next returns the delay before retry number attempt (0-based).
func (b Backoff) Next(attempt int) time.Duration {
	r := b.Rand
	if r == nil {
		r = rand.Float64
	}
	return time.Duration(r() * float64(b.Ceiling(attempt)))
}
