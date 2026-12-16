package engine

import (
	"math/rand/v2"
	"time"
)

// RetryPolicy controls how a failing step is retried.
type RetryPolicy struct {
	MaxAttempts int           // total attempts including the first; >= 1
	Base        time.Duration // delay before the second attempt (before jitter)
	Max         time.Duration // cap on the delay
}

// DefaultRetry is used when a step sets no policy.
var DefaultRetry = RetryPolicy{MaxAttempts: 10, Base: 50 * time.Millisecond, Max: 5 * time.Second}

// Backoff returns the delay after failed attempt number attempt (1-based):
// exponential growth from Base, capped at Max, with "equal jitter" (half fixed,
// half random) so many workflows that failed together do not retry together.
// r supplies the randomness; it is never used by workflow code, only by the
// engine to pick a wake-up time, so it does not affect replay.
func (p RetryPolicy) Backoff(attempt int, r *rand.Rand) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := p.Base
	for i := 1; i < attempt && d < p.Max; i++ {
		d *= 2
	}
	if d > p.Max {
		d = p.Max
	}
	half := d / 2
	if half <= 0 {
		return d
	}
	return half + time.Duration(r.Int64N(int64(half)+1))
}
