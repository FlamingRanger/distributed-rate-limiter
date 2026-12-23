// [FILE: gateway/internal/limiter/breaker_helpers_test.go]
package limiter_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
)

var errP3Scripted = errors.New("scripted redis failure")

// p3Scripted is a fake primary Limiter that fails or blocks on demand.
type p3Scripted struct {
	failing atomic.Bool // return errP3Scripted
	invalid atomic.Bool // return a wrapped ErrInvalidPolicy
	calls   atomic.Int64

	mu      sync.Mutex
	gate    chan struct{} // when non-nil, Allow blocks until it is closed
	entered chan struct{} // when non-nil, signalled (non-blocking) on entry
}

func (s *p3Scripted) setGate(entered, gate chan struct{}) {
	s.mu.Lock()
	s.entered, s.gate = entered, gate
	s.mu.Unlock()
}

func (s *p3Scripted) Allow(_ context.Context, _ string, p limiter.Policy) (limiter.Decision, error) {
	s.calls.Add(1)
	s.mu.Lock()
	gate, entered := s.gate, s.entered
	s.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if gate != nil {
		<-gate
	}
	if s.invalid.Load() {
		return limiter.Decision{}, fmt.Errorf("%w: scripted", limiter.ErrInvalidPolicy)
	}
	if s.failing.Load() {
		return limiter.Decision{}, errP3Scripted
	}
	return limiter.Decision{Allowed: true, Limit: p.Limit, Remaining: 7}, nil
}

// p3NewBreaker wires a Breaker (default thresholds) over primary and a
// 2-replica LocalFallback, both on the same fake clock.
func p3NewBreaker(t *testing.T, primary limiter.Limiter, clk limiter.Clock) (*limiter.Breaker, *limiter.LocalFallback) {
	t.Helper()
	fb := limiter.NewLocalFallback(limiter.LocalFallbackConfig{Replicas: 2, Clock: clk})
	b, err := limiter.NewBreaker(primary, fb, limiter.BreakerConfig{Clock: clk})
	if err != nil {
		t.Fatalf("NewBreaker: %v", err)
	}
	return b, fb
}

// p3Trip makes the primary fail until the breaker opens (uses distinct keys so
// the tripping requests do not drain the key a test later measures).
func p3Trip(t *testing.T, b *limiter.Breaker, prim *p3Scripted, p limiter.Policy) {
	t.Helper()
	prim.failing.Store(true)
	for i := 0; i < limiter.DefaultFailureThreshold; i++ {
		if _, err := b.Allow(context.Background(), fmt.Sprintf("trip-%d", i), p); err != nil {
			t.Fatalf("tripping request %d returned an error: %v", i, err)
		}
	}
	if got := b.State(); got != limiter.StateOpen {
		t.Fatalf("state after %d failures = %v, want open", limiter.DefaultFailureThreshold, got)
	}
}
