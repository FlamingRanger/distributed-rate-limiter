// Package limiter defines the rate-limiting contract shared by the Redis
// limiter, the in-memory fallback, and the circuit breaker.
package limiter

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
)

// Algorithm selects the rate-limiting strategy for a rule.
type Algorithm string

const (
	// TokenBucket allows bursts up to Limit, refilling at RefillPerSec.
	TokenBucket Algorithm = "token_bucket"
	// SlidingWindow allows at most Limit requests per Window, weighting the
	// previous window to smooth boundary spikes.
	SlidingWindow Algorithm = "sliding_window"
)

// ErrInvalidPolicy is returned (wrapped) when a Policy fails validation.
var ErrInvalidPolicy = errors.New("invalid policy")

// Policy is the numeric configuration for one limiter check.
//
//   - TokenBucket:   Limit is the burst capacity, RefillPerSec the refill rate.
//   - SlidingWindow: Limit is max requests per Window.
type Policy struct {
	Algorithm    Algorithm
	Limit        int64
	RefillPerSec float64
	Window       time.Duration
	OnFailure    FailurePolicy
}

// Validate reports whether the policy can be safely sent to a limiter.
func (p Policy) Validate() error {
	if p.Limit <= 0 {
		return fmt.Errorf("%w: limit must be > 0, got %d", ErrInvalidPolicy, p.Limit)
	}
	switch p.Algorithm {
	case TokenBucket:
		if p.RefillPerSec <= 0 || math.IsNaN(p.RefillPerSec) || math.IsInf(p.RefillPerSec, 0) {
			return fmt.Errorf("%w: refill_rate_per_sec must be a finite number > 0, got %v", ErrInvalidPolicy, p.RefillPerSec)
		}
	case SlidingWindow:
		if p.Window < time.Millisecond {
			return fmt.Errorf("%w: window must be >= 1ms, got %v", ErrInvalidPolicy, p.Window)
		}
	default:
		return fmt.Errorf("%w: unknown algorithm %q", ErrInvalidPolicy, p.Algorithm)
	}
	return nil
}

// Decision is the outcome of one quota check.
type Decision struct {
	Allowed    bool          // false means respond 429
	Limit      int64         // for X-RateLimit-Limit
	Remaining  int64         // for X-RateLimit-Remaining
	RetryAfter time.Duration // for Retry-After (only meaningful when !Allowed)
	Reset      time.Duration // time until quota is fully restored, for X-RateLimit-Reset
}

// Limiter checks and consumes one unit of quota for key under policy p.
type Limiter interface {
	Allow(ctx context.Context, key string, p Policy) (Decision, error)
}
