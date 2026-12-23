// [FILE: gateway/internal/limiter/phase3_helpers_test.go]
package limiter_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
)

// p3NoRefill is a refill so slow that no token returns during a test.
const p3NoRefill = 0.0001

// p3Clock is a manually advanced, goroutine-safe fake clock.
type p3Clock struct {
	mu  sync.Mutex
	now time.Time
}

func newP3Clock() *p3Clock {
	return &p3Clock{now: time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)}
}

func (c *p3Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *p3Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func p3TokenPolicy(limit int64, refillPerSec float64) limiter.Policy {
	return limiter.Policy{Algorithm: limiter.TokenBucket, Limit: limit, RefillPerSec: refillPerSec}
}

func p3WindowPolicy(limit int64, window time.Duration) limiter.Policy {
	return limiter.Policy{Algorithm: limiter.SlidingWindow, Limit: limit, Window: window}
}

func p3NewFallback(replicas, maxKeysPerShard int, idleTTL time.Duration, clk limiter.Clock) *limiter.LocalFallback {
	return limiter.NewLocalFallback(limiter.LocalFallbackConfig{
		Replicas:        replicas,
		MaxKeysPerShard: maxKeysPerShard,
		IdleTTL:         idleTTL,
		Clock:           clk,
	})
}

// p3CountAllowed calls Allow n times on one key and returns how many passed.
func p3CountAllowed(t *testing.T, l limiter.Limiter, key string, p limiter.Policy, n int) int {
	t.Helper()
	allowed := 0
	for i := 0; i < n; i++ {
		d, err := l.Allow(context.Background(), key, p)
		if err != nil {
			t.Fatalf("Allow(%q) #%d: %v", key, i, err)
		}
		if d.Allowed {
			allowed++
		}
	}
	return allowed
}

// p3SameShardKeys returns n distinct keys that all hash to the same shard.
func p3SameShardKeys(f *limiter.LocalFallback, n int) []string {
	target := f.ShardFor("same-0")
	keys := []string{"same-0"}
	for i := 1; len(keys) < n; i++ {
		k := fmt.Sprintf("same-%d", i)
		if f.ShardFor(k) == target {
			keys = append(keys, k)
		}
	}
	return keys
}
