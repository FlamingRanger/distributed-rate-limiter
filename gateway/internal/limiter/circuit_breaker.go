// [FILE: gateway/internal/limiter/circuit_breaker.go]
package limiter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultFailureThreshold is the number of consecutive Redis failures that trips the breaker.
	DefaultFailureThreshold = 5
	// DefaultFailureWindow is how long a failure streak may last before it restarts.
	DefaultFailureWindow = 2 * time.Second
	// DefaultOpenDuration is how long the breaker stays Open before probing Redis.
	DefaultOpenDuration = 10 * time.Second
)

// State is the circuit breaker state.
type State int32

const (
	// StateClosed sends every request to Redis.
	StateClosed State = iota
	// StateOpen bypasses Redis entirely and serves from the failure policy.
	StateOpen
	// StateHalfOpen lets exactly one probe request reach Redis.
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return fmt.Sprintf("state(%d)", int32(s))
	}
}

// BreakerConfig configures a Breaker. Zero values select the defaults.
type BreakerConfig struct {
	FailureThreshold int           // default 5
	FailureWindow    time.Duration // default 2s
	OpenDuration     time.Duration // default 10s
	Clock            Clock         // default SystemClock
}

// BreakerStats is a point-in-time snapshot for telemetry and the dashboard.
type BreakerStats struct {
	State State
	// Trips counts every transition into Open (initial trips and failed probes).
	Trips uint64
	// RedisErrors counts failures attributed to Redis (timeouts, connection
	// errors, bad replies). ErrInvalidPolicy and caller cancellations are excluded.
	RedisErrors uint64
	// LocalServed counts requests answered by the local fallback.
	LocalServed uint64
	// FailOpenServed counts requests allowed by the fail_open policy.
	FailOpenServed uint64
}

// Degraded reports whether the dashboard should show
// "DEGRADED - LOCAL FALLBACK" instead of "HEALTHY".
func (s BreakerStats) Degraded() bool { return s.State != StateClosed }

type admission int

const (
	admitPrimary admission = iota
	admitProbe
	admitFallback
)

// Breaker wraps a primary Limiter (Redis) with a three-state circuit breaker
// and a per-route failure policy. It satisfies Limiter, so callers see one
// limiter. While Redis is failing, requests are answered by the fallback
// Limiter (fallback_local) or allowed outright (fail_open), never dropped.
//
// Redis is never called while the state lock is held.
type Breaker struct {
	primary  Limiter
	fallback Limiter
	cfg      BreakerConfig
	clock    Clock

	mu            sync.Mutex
	state         State
	consecutive   int
	streakStart   time.Time
	openedAt      time.Time
	probeInFlight bool

	trips          atomic.Uint64
	redisErrors    atomic.Uint64
	localServed    atomic.Uint64
	failOpenServed atomic.Uint64
}

var _ Limiter = (*Breaker)(nil)

// NewBreaker wraps primary with a circuit breaker that degrades to fallback.
func NewBreaker(primary, fallback Limiter, cfg BreakerConfig) (*Breaker, error) {
	if primary == nil || fallback == nil {
		return nil, errors.New("breaker: primary and fallback limiters are required")
	}
	if cfg.FailureThreshold < 1 {
		cfg.FailureThreshold = DefaultFailureThreshold
	}
	if cfg.FailureWindow <= 0 {
		cfg.FailureWindow = DefaultFailureWindow
	}
	if cfg.OpenDuration <= 0 {
		cfg.OpenDuration = DefaultOpenDuration
	}
	if cfg.Clock == nil {
		cfg.Clock = SystemClock()
	}
	return &Breaker{primary: primary, fallback: fallback, cfg: cfg, clock: cfg.Clock}, nil
}

// State returns the current breaker state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Degraded reports whether Redis is currently being bypassed or probed.
func (b *Breaker) Degraded() bool { return b.State() != StateClosed }

// Stats returns a snapshot of the state and counters.
func (b *Breaker) Stats() BreakerStats {
	return BreakerStats{
		State:          b.State(),
		Trips:          b.trips.Load(),
		RedisErrors:    b.redisErrors.Load(),
		LocalServed:    b.localServed.Load(),
		FailOpenServed: b.failOpenServed.Load(),
	}
}

// Allow implements Limiter.
//
// Invalid input (empty key, bad policy, unknown failure policy) is rejected up
// front, so it can never be counted as a Redis failure or consume the single
// Half-Open probe slot.
func (b *Breaker) Allow(ctx context.Context, key string, p Policy) (Decision, error) {
	if key == "" {
		return Decision{}, fmt.Errorf("%w: empty key", ErrInvalidPolicy)
	}
	if err := p.Validate(); err != nil {
		return Decision{}, err
	}
	if err := p.OnFailure.Validate(); err != nil {
		return Decision{}, err
	}

	switch b.admit() {
	case admitFallback:
		return b.degraded(ctx, key, p)
	case admitProbe:
		return b.callPrimary(ctx, key, p, true)
	default:
		return b.callPrimary(ctx, key, p, false)
	}
}

// admit decides where a request goes and performs Open -> Half-Open.
func (b *Breaker) admit() admission {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case StateOpen:
		if b.clock.Now().Sub(b.openedAt) >= b.cfg.OpenDuration {
			b.state = StateHalfOpen
			b.probeInFlight = true
			return admitProbe
		}
		return admitFallback
	case StateHalfOpen:
		if !b.probeInFlight {
			b.probeInFlight = true
			return admitProbe
		}
		return admitFallback
	default:
		return admitPrimary
	}
}

func (b *Breaker) callPrimary(ctx context.Context, key string, p Policy, probe bool) (Decision, error) {
	d, err := b.primary.Allow(ctx, key, p)
	if err == nil {
		b.recordSuccess(probe)
		return d, nil
	}
	// A bad policy is the caller's bug, not a Redis failure.
	if errors.Is(err, ErrInvalidPolicy) {
		b.releaseProbe(probe)
		return Decision{}, err
	}
	// The caller gave up (client disconnected, parent deadline); not Redis's fault.
	if cerr := ctx.Err(); cerr != nil {
		b.releaseProbe(probe)
		return Decision{}, fmt.Errorf("breaker: %w", cerr)
	}
	b.redisErrors.Add(1)
	b.recordFailure(probe)
	return b.degraded(ctx, key, p)
}

// degraded answers a request without Redis according to p.OnFailure.
func (b *Breaker) degraded(ctx context.Context, key string, p Policy) (Decision, error) {
	if p.OnFailure == FailOpen {
		b.failOpenServed.Add(1)
		return Decision{Allowed: true, Limit: p.Limit, Remaining: p.Limit}, nil
	}
	b.localServed.Add(1)
	return b.fallback.Allow(ctx, key, p)
}

func (b *Breaker) recordSuccess(probe bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if probe {
		b.probeInFlight = false
		b.state = StateClosed
		b.consecutive = 0
		return
	}
	// Ignore stale successes that finish after the breaker already opened.
	if b.state == StateClosed {
		b.consecutive = 0
	}
}

func (b *Breaker) recordFailure(probe bool) {
	now := b.clock.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	if probe {
		b.probeInFlight = false
		b.tripLocked(now)
		return
	}
	if b.state != StateClosed {
		return // stale failure from a request admitted before the breaker opened
	}
	if b.consecutive == 0 || now.Sub(b.streakStart) > b.cfg.FailureWindow {
		b.consecutive = 1
		b.streakStart = now
	} else {
		b.consecutive++
	}
	if b.consecutive >= b.cfg.FailureThreshold {
		b.tripLocked(now)
	}
}

// releaseProbe frees the Half-Open probe slot when a probe ended without a
// verdict about Redis; the breaker stays Half-Open and the next request probes.
func (b *Breaker) releaseProbe(probe bool) {
	if !probe {
		return
	}
	b.mu.Lock()
	b.probeInFlight = false
	b.mu.Unlock()
}

func (b *Breaker) tripLocked(now time.Time) {
	b.state = StateOpen
	b.openedAt = now
	b.consecutive = 0
	b.trips.Add(1)
}
