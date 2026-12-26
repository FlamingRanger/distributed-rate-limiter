package limiter_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
)

// cbNew builds a breaker with default thresholds and one fake clock.
func cbNew(t *testing.T) (*limiter.Breaker, *p3Scripted, *p3Clock) {
	t.Helper()
	clk := newP3Clock()
	primary := &p3Scripted{}
	fallback := limiter.NewLocalFallback(limiter.LocalFallbackConfig{Replicas: 2, Clock: clk})
	b, err := limiter.NewBreaker(primary, fallback, limiter.BreakerConfig{Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	return b, primary, clk
}

func cbPolicy() limiter.Policy { return p3TokenPolicy(10, 0.0001) }

func cbCall(t *testing.T, b *limiter.Breaker, key string) limiter.Decision {
	t.Helper()
	d, err := b.Allow(context.Background(), key, cbPolicy())
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	return d
}

func cbWantState(t *testing.T, b *limiter.Breaker, want limiter.State) {
	t.Helper()
	if got := b.State(); got != want {
		t.Fatalf("state = %v, want %v", got, want)
	}
}

func cbFail(t *testing.T, b *limiter.Breaker, p *p3Scripted, n int) {
	t.Helper()
	p.failing.Store(true)
	for i := range n {
		cbCall(t, b, fmt.Sprint("fail", i))
	}
}

func TestBreaker_TripsAfterFiveConsecutiveFailures(t *testing.T) {
	b, p, _ := cbNew(t)
	cbFail(t, b, p, 4)
	cbWantState(t, b, limiter.StateClosed)
	cbFail(t, b, p, 1)
	cbWantState(t, b, limiter.StateOpen)

	cbCall(t, b, "after")
	if got := p.calls.Load(); got != 5 {
		t.Fatalf("primary calls = %d, want 5 (open breaker must skip Redis)", got)
	}
	if s := b.Stats(); s.Trips != 1 || s.RedisErrors != 5 || s.LocalServed != 6 || !s.Degraded() {
		t.Fatalf("stats = %+v", s)
	}
}

func TestBreaker_SuccessResetsStreak(t *testing.T) {
	b, p, _ := cbNew(t)
	cbFail(t, b, p, 4)
	p.failing.Store(false)
	cbCall(t, b, "ok")
	cbFail(t, b, p, 4)
	cbWantState(t, b, limiter.StateClosed)
}

func TestBreaker_FailuresOutsideWindowDoNotTrip(t *testing.T) {
	b, p, clk := cbNew(t)
	cbFail(t, b, p, 4)
	clk.Advance(limiter.DefaultFailureWindow + time.Millisecond)
	cbFail(t, b, p, 4)
	cbWantState(t, b, limiter.StateClosed)
}

func TestBreaker_ProbeSuccessCloses(t *testing.T) {
	b, p, clk := cbNew(t)
	cbFail(t, b, p, 5)
	p.failing.Store(false)
	clk.Advance(limiter.DefaultOpenDuration)
	cbCall(t, b, "probe")
	cbWantState(t, b, limiter.StateClosed)
}

func TestBreaker_ProbeFailureReopens(t *testing.T) {
	b, p, clk := cbNew(t)
	cbFail(t, b, p, 5)
	clk.Advance(limiter.DefaultOpenDuration)
	cbCall(t, b, "probe")
	cbWantState(t, b, limiter.StateOpen)
	if got := b.Stats().Trips; got != 2 {
		t.Fatalf("trips = %d, want 2", got)
	}
}

func TestBreaker_OnlyOneProbeInHalfOpen(t *testing.T) {
	b, p, clk := cbNew(t)
	cbFail(t, b, p, 5)
	p.failing.Store(false)
	clk.Advance(limiter.DefaultOpenDuration)

	entered, gate := make(chan struct{}, 1), make(chan struct{})
	p.setGate(entered, gate)
	done := make(chan error, 1)
	go func() {
		_, err := b.Allow(context.Background(), "probe", cbPolicy())
		done <- err
	}()
	<-entered
	cbWantState(t, b, limiter.StateHalfOpen)
	for i := range 20 {
		cbCall(t, b, fmt.Sprint("other", i))
	}
	if got := p.calls.Load(); got != 6 {
		t.Fatalf("primary calls = %d, want 6 (5 failures and 1 probe)", got)
	}
	close(gate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	cbWantState(t, b, limiter.StateClosed)
}

func TestBreaker_InvalidPolicyIsNotARedisFailure(t *testing.T) {
	b, p, _ := cbNew(t)
	p.invalid.Store(true)
	for range 10 {
		_, err := b.Allow(context.Background(), "k", cbPolicy())
		if !errors.Is(err, limiter.ErrInvalidPolicy) {
			t.Fatalf("err = %v", err)
		}
	}
	cbWantState(t, b, limiter.StateClosed)
	if got := b.Stats().RedisErrors; got != 0 {
		t.Fatalf("redis errors = %d", got)
	}
}

func TestBreaker_CallerCancellationIsNotARedisFailure(t *testing.T) {
	b, p, _ := cbNew(t)
	p.failing.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 10 {
		if _, err := b.Allow(ctx, "k", cbPolicy()); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	}
	cbWantState(t, b, limiter.StateClosed)
}

func TestBreaker_FailOpenPolicy(t *testing.T) {
	b, p, _ := cbNew(t)
	p.failing.Store(true)
	policy := cbPolicy()
	policy.OnFailure = limiter.FailOpen
	for range 30 {
		d, err := b.Allow(context.Background(), "k", policy)
		if err != nil || !d.Allowed {
			t.Fatalf("d = %+v, err = %v", d, err)
		}
	}
	if got := b.Stats().FailOpenServed; got != 30 {
		t.Fatalf("fail open served = %d", got)
	}
}

func TestBreaker_FallbackLocalEnforcesScaledQuota(t *testing.T) {
	b, p, _ := cbNew(t)
	p.failing.Store(true)
	allowed := 0
	for range 20 {
		if cbCall(t, b, "same").Allowed {
			allowed++
		}
	}
	if allowed != 5 { // ceil(10 / 2 replicas)
		t.Fatalf("allowed = %d, want 5", allowed)
	}
}

func TestBreaker_ConcurrentUse(t *testing.T) {
	b, p, _ := cbNew(t)
	p.failing.Store(true)
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			for i := range 100 {
				if _, err := b.Allow(context.Background(), fmt.Sprint(i), cbPolicy()); err != nil {
					t.Error(err)
					return
				}
				_ = b.Stats()
			}
		})
	}
	wg.Wait()
	cbWantState(t, b, limiter.StateOpen)
}
