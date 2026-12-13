package limiter_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
)

// Generous timeout for tests: the race detector slows everything down, and the
// strict 5ms production budget is exercised separately.
const testTimeout = 2 * time.Second

func redisAddr() string {
	if v := os.Getenv("REDIS_ADDR"); v != "" {
		return v
	}
	return "localhost:6379"
}

// newClient connects to Redis or skips the test if it is not running.
func newClient(t *testing.T) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: redisAddr()})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		_ = c.Close()
		t.Skipf("redis not reachable at %s (run `make redis-up`): %v", redisAddr(), err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func newLimiter(t *testing.T, c *redis.Client, timeout time.Duration) *limiter.RedisLimiter {
	t.Helper()
	l, err := limiter.NewRedisLimiter(context.Background(), c, timeout)
	if err != nil {
		t.Fatalf("NewRedisLimiter: %v", err)
	}
	return l
}

// uniqueKey returns a key no other test run will touch and deletes it (and the
// sliding-window sub-keys derived from it) when the test ends.
func uniqueKey(t *testing.T, c *redis.Client) string {
	t.Helper()
	key := fmt.Sprintf("rl:test:%s:%d", t.Name(), time.Now().UnixNano())
	t.Cleanup(func() {
		ctx := context.Background()
		iter := c.Scan(ctx, 0, key+"*", 100).Iterator()
		for iter.Next(ctx) {
			c.Del(ctx, iter.Val())
		}
	})
	return key
}

// burst fires `total` simultaneous Allow calls spread round-robin across the
// given limiters (each limiter models one gateway replica) and counts outcomes.
func burst(t *testing.T, ls []*limiter.RedisLimiter, key string, p limiter.Policy, total int) (allowed, rejected int64) {
	t.Helper()
	var (
		wg      sync.WaitGroup
		a, r, e atomic.Int64
	)
	start := make(chan struct{})
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(l *limiter.RedisLimiter) {
			defer wg.Done()
			<-start
			d, err := l.Allow(context.Background(), key, p)
			switch {
			case err != nil:
				e.Add(1)
			case d.Allowed:
				a.Add(1)
			default:
				r.Add(1)
			}
		}(ls[i%len(ls)])
	}
	close(start)
	wg.Wait()
	if n := e.Load(); n != 0 {
		t.Fatalf("%d Allow calls returned errors", n)
	}
	return a.Load(), r.Load()
}

func TestTokenBucket_BurstThenReject(t *testing.T) {
	c := newClient(t)
	l := newLimiter(t, c, testTimeout)
	key := uniqueKey(t, c)
	p := limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 5, RefillPerSec: 1}
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		d, err := l.Allow(ctx, key, p)
		if err != nil {
			t.Fatalf("request %d: %v", i+1, err)
		}
		if !d.Allowed {
			t.Fatalf("request %d: want allowed, got rejected", i+1)
		}
		if want := int64(4 - i); d.Remaining != want {
			t.Fatalf("request %d: remaining = %d, want %d", i+1, d.Remaining, want)
		}
		if d.Limit != 5 {
			t.Fatalf("request %d: limit = %d, want 5", i+1, d.Limit)
		}
	}

	d, err := l.Allow(ctx, key, p)
	if err != nil {
		t.Fatalf("request 6: %v", err)
	}
	if d.Allowed {
		t.Fatal("request 6: want rejected, got allowed")
	}
	if d.Remaining != 0 {
		t.Fatalf("request 6: remaining = %d, want 0", d.Remaining)
	}
	if d.RetryAfter <= 0 || d.RetryAfter > time.Second {
		t.Fatalf("request 6: retry_after = %v, want in (0, 1s]", d.RetryAfter)
	}
	if d.Reset <= 0 {
		t.Fatalf("request 6: reset = %v, want > 0", d.Reset)
	}
}

func TestTokenBucket_RefillOverTime(t *testing.T) {
	c := newClient(t)
	l := newLimiter(t, c, testTimeout)
	key := uniqueKey(t, c)
	p := limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 2, RefillPerSec: 20} // 1 token / 50ms
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		if d, err := l.Allow(ctx, key, p); err != nil || !d.Allowed {
			t.Fatalf("drain %d: allowed=%v err=%v", i+1, d.Allowed, err)
		}
	}
	if d, err := l.Allow(ctx, key, p); err != nil || d.Allowed {
		t.Fatalf("empty bucket: allowed=%v err=%v, want rejected", d.Allowed, err)
	}

	time.Sleep(150 * time.Millisecond) // refills well past capacity; must cap at 2

	d, err := l.Allow(ctx, key, p)
	if err != nil || !d.Allowed {
		t.Fatalf("after refill: allowed=%v err=%v, want allowed", d.Allowed, err)
	}
	if d.Remaining > 1 {
		t.Fatalf("after refill: remaining = %d, want <= 1 (bucket must cap at capacity)", d.Remaining)
	}
}

func TestSlidingWindow_LimitThenReject(t *testing.T) {
	c := newClient(t)
	l := newLimiter(t, c, testTimeout)
	key := uniqueKey(t, c)
	p := limiter.Policy{Algorithm: limiter.SlidingWindow, Limit: 5, Window: time.Hour}
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		d, err := l.Allow(ctx, key, p)
		if err != nil {
			t.Fatalf("request %d: %v", i+1, err)
		}
		if !d.Allowed {
			t.Fatalf("request %d: want allowed, got rejected", i+1)
		}
		if want := int64(4 - i); d.Remaining != want {
			t.Fatalf("request %d: remaining = %d, want %d", i+1, d.Remaining, want)
		}
	}

	d, err := l.Allow(ctx, key, p)
	if err != nil {
		t.Fatalf("request 6: %v", err)
	}
	if d.Allowed {
		t.Fatal("request 6: want rejected, got allowed")
	}
	if d.RetryAfter <= 0 || d.RetryAfter > time.Hour {
		t.Fatalf("request 6: retry_after = %v, want in (0, 1h]", d.RetryAfter)
	}
}

func TestSlidingWindow_RecoversAfterWindowsElapse(t *testing.T) {
	c := newClient(t)
	l := newLimiter(t, c, testTimeout)
	key := uniqueKey(t, c)
	p := limiter.Policy{Algorithm: limiter.SlidingWindow, Limit: 3, Window: 500 * time.Millisecond}
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if d, err := l.Allow(ctx, key, p); err != nil || !d.Allowed {
			t.Fatalf("request %d: allowed=%v err=%v", i+1, d.Allowed, err)
		}
	}

	time.Sleep(1100 * time.Millisecond) // > 2 full windows: old counts are out of range

	d, err := l.Allow(ctx, key, p)
	if err != nil || !d.Allowed {
		t.Fatalf("after windows elapsed: allowed=%v err=%v, want allowed", d.Allowed, err)
	}
}

// Two limiters on two separate Redis clients model two gateway replicas.
// 200 simultaneous requests against a 50-token bucket must admit exactly 50.
func TestTokenBucket_ConcurrentNoQuotaLeak(t *testing.T) {
	c1, c2 := newClient(t), newClient(t)
	ls := []*limiter.RedisLimiter{newLimiter(t, c1, testTimeout), newLimiter(t, c2, testTimeout)}
	key := uniqueKey(t, c1)
	p := limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 50, RefillPerSec: 1.0 / 3600} // effectively no refill

	allowed, rejected := burst(t, ls, key, p, 200)
	if allowed != 50 || rejected != 150 {
		t.Fatalf("allowed=%d rejected=%d, want exactly 50 allowed and 150 rejected", allowed, rejected)
	}
}

func TestSlidingWindow_ConcurrentNoQuotaLeak(t *testing.T) {
	c1, c2 := newClient(t), newClient(t)
	ls := []*limiter.RedisLimiter{newLimiter(t, c1, testTimeout), newLimiter(t, c2, testTimeout)}
	key := uniqueKey(t, c1)
	p := limiter.Policy{Algorithm: limiter.SlidingWindow, Limit: 100, Window: time.Hour}

	allowed, rejected := burst(t, ls, key, p, 400)
	if allowed != 100 || rejected != 300 {
		t.Fatalf("allowed=%d rejected=%d, want exactly 100 allowed and 300 rejected", allowed, rejected)
	}
}

// Simulates a Redis restart/failover that forgets cached scripts: the limiter
// must transparently reload them (NOSCRIPT -> SCRIPT LOAD -> retry).
func TestRedisLimiter_RecoversFromScriptFlush(t *testing.T) {
	c := newClient(t)
	l := newLimiter(t, c, testTimeout)
	key := uniqueKey(t, c)
	p := limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 3, RefillPerSec: 1}

	if err := c.ScriptFlush(context.Background()).Err(); err != nil {
		t.Fatalf("ScriptFlush: %v", err)
	}
	d, err := l.Allow(context.Background(), key, p)
	if err != nil {
		t.Fatalf("Allow after flush: %v", err)
	}
	if !d.Allowed {
		t.Fatal("Allow after flush: want allowed")
	}
}

// An already-expired deadline must surface as an error (never a silent allow),
// which is what the Phase 3 circuit breaker counts as a failure.
func TestRedisLimiter_TimeoutReturnsError(t *testing.T) {
	c := newClient(t)
	l := newLimiter(t, c, time.Nanosecond)
	key := uniqueKey(t, c)
	p := limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 3, RefillPerSec: 1}

	if _, err := l.Allow(context.Background(), key, p); err == nil {
		t.Fatal("Allow with 1ns timeout: want error, got nil")
	}
}
