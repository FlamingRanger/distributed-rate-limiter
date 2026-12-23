// [FILE: gateway/internal/limiter/local_fallback_test.go]
package limiter_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
)

func TestLocalFallback_ScaledQuota(t *testing.T) {
	cases := []struct {
		name     string
		replicas int
		limit    int64
		want     int
	}{
		{"two replicas, even limit", 2, 10, 5},
		{"three replicas round up", 3, 10, 4},
		{"odd limit rounds up", 2, 7, 4},
		{"limit of one keeps one", 2, 1, 1},
		{"single replica keeps all", 1, 10, 10},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := p3NewFallback(c.replicas, 0, 0, newP3Clock())
			got := p3CountAllowed(t, f, "k", p3TokenPolicy(c.limit, p3NoRefill), int(c.limit)+5)
			if got != c.want {
				t.Fatalf("replicas=%d limit=%d: allowed %d, want %d", c.replicas, c.limit, got, c.want)
			}
		})
	}
}

func TestLocalFallback_RefillWithFakeClock(t *testing.T) {
	clk := newP3Clock()
	f := p3NewFallback(2, 0, 0, clk)
	p := p3TokenPolicy(8, 2) // scaled: capacity 4, refill 1 token/s

	if got := p3CountAllowed(t, f, "k", p, 10); got != 4 {
		t.Fatalf("initial burst: allowed %d, want 4", got)
	}
	clk.Advance(time.Second)
	if got := p3CountAllowed(t, f, "k", p, 5); got != 1 {
		t.Fatalf("after 1s: allowed %d, want 1", got)
	}
	clk.Advance(time.Minute)
	if got := p3CountAllowed(t, f, "k", p, 10); got != 4 {
		t.Fatalf("after 1m: allowed %d, want 4 (capped at capacity)", got)
	}
}

func TestLocalFallback_SlidingWindowPolicyApproximated(t *testing.T) {
	clk := newP3Clock()
	f := p3NewFallback(2, 0, 0, clk)
	p := p3WindowPolicy(10, 10*time.Second) // scaled: capacity 5, refill 0.5/s

	if got := p3CountAllowed(t, f, "k", p, 5); got != 5 {
		t.Fatalf("allowed %d, want 5", got)
	}
	d, err := f.Allow(context.Background(), "k", p)
	if err != nil {
		t.Fatal(err)
	}
	if d.Allowed {
		t.Fatal("6th request allowed, want rejected")
	}
	if d.Limit != 5 {
		t.Fatalf("Limit = %d, want scaled capacity 5", d.Limit)
	}
	if d.RetryAfter != 2*time.Second {
		t.Fatalf("RetryAfter = %v, want 2s", d.RetryAfter)
	}
	clk.Advance(2 * time.Second)
	if got := p3CountAllowed(t, f, "k", p, 3); got != 1 {
		t.Fatalf("after 2s: allowed %d, want 1", got)
	}
}

func TestLocalFallback_ConcurrentNoQuotaLeak(t *testing.T) {
	f := p3NewFallback(2, 0, 0, newP3Clock())
	ctx := context.Background()

	// One hot key hit by 1000 goroutines released together.
	hot := p3TokenPolicy(100, p3NoRefill) // scaled capacity 50
	var allowed, rejected atomic.Int64
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			d, err := f.Allow(ctx, "hot", hot)
			if err != nil {
				t.Errorf("Allow: %v", err)
				return
			}
			if d.Allowed {
				allowed.Add(1)
			} else {
				rejected.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if allowed.Load() != 50 || rejected.Load() != 950 {
		t.Fatalf("hot key: allowed=%d rejected=%d, want 50/950", allowed.Load(), rejected.Load())
	}

	// Fifty keys, twenty concurrent requests each; every key gets exactly 5.
	many := p3TokenPolicy(10, p3NoRefill) // scaled capacity 5
	var perKey [50]atomic.Int64
	start2 := make(chan struct{})
	var wg2 sync.WaitGroup
	for k := 0; k < 50; k++ {
		for r := 0; r < 20; r++ {
			wg2.Add(1)
			go func(k int) {
				defer wg2.Done()
				<-start2
				d, err := f.Allow(ctx, fmt.Sprintf("multi-%d", k), many)
				if err != nil {
					t.Errorf("Allow: %v", err)
					return
				}
				if d.Allowed {
					perKey[k].Add(1)
				}
			}(k)
		}
	}
	close(start2)
	wg2.Wait()
	for k := range perKey {
		if got := perKey[k].Load(); got != 5 {
			t.Fatalf("key multi-%d: allowed %d, want 5", k, got)
		}
	}
}

func TestLocalFallback_ShardDistribution(t *testing.T) {
	f := p3NewFallback(2, 1000, time.Hour, newP3Clock())
	p := p3TokenPolicy(10, p3NoRefill)
	const keys = 10000
	for i := 0; i < keys; i++ {
		if _, err := f.Allow(context.Background(), fmt.Sprintf("user-%d", i), p); err != nil {
			t.Fatal(err)
		}
	}
	lens := f.ShardLens()
	if len(lens) != limiter.NumShards {
		t.Fatalf("ShardLens has %d entries, want %d", len(lens), limiter.NumShards)
	}
	sum, max := 0, 0
	for i, n := range lens {
		if n == 0 {
			t.Fatalf("shard %d is empty", i)
		}
		sum += n
		if n > max {
			max = n
		}
	}
	if sum != keys || f.Len() != keys {
		t.Fatalf("total keys: sum=%d Len=%d, want %d", sum, f.Len(), keys)
	}
	if avg := keys / limiter.NumShards; max > 2*avg {
		t.Fatalf("largest shard has %d keys, more than 2x the average %d", max, avg)
	}
}

func TestLocalFallback_LRUBoundsMemory(t *testing.T) {
	f := p3NewFallback(2, 4, time.Hour, newP3Clock())
	p := p3TokenPolicy(10, p3NoRefill)
	const keys = 5000
	for i := 0; i < keys; i++ {
		if _, err := f.Allow(context.Background(), fmt.Sprintf("k-%d", i), p); err != nil {
			t.Fatal(err)
		}
	}
	if f.Len() > 4*limiter.NumShards {
		t.Fatalf("Len = %d, want <= %d", f.Len(), 4*limiter.NumShards)
	}
	if got, want := f.Evictions(), uint64(keys-f.Len()); got != want {
		t.Fatalf("Evictions = %d, want %d (inserted - kept)", got, want)
	}
}

func TestLocalFallback_LRUKeepsRecentlyUsed(t *testing.T) {
	f := p3NewFallback(2, 2, time.Hour, newP3Clock())
	keys := p3SameShardKeys(f, 3)
	a, b, c := keys[0], keys[1], keys[2]
	p := p3TokenPolicy(4, p3NoRefill) // scaled capacity 2

	if got := p3CountAllowed(t, f, a, p, 3); got != 2 {
		t.Fatalf("a: allowed %d, want 2", got)
	}
	if got := p3CountAllowed(t, f, b, p, 3); got != 2 {
		t.Fatalf("b: allowed %d, want 2", got)
	}
	// Touch a so that b becomes the least recently used key in the shard.
	if got := p3CountAllowed(t, f, a, p, 1); got != 0 {
		t.Fatal("a should still be drained")
	}
	// Inserting c must evict b, not a.
	if got := p3CountAllowed(t, f, c, p, 1); got != 1 {
		t.Fatal("c should start with a full bucket")
	}
	if got := p3CountAllowed(t, f, a, p, 1); got != 0 {
		t.Fatal("a was evicted but it was recently used")
	}
	if got := p3CountAllowed(t, f, b, p, 1); got != 1 {
		t.Fatal("b should have been evicted and restart with a full bucket")
	}
}

func TestLocalFallback_IdleFullBucketsAreEvicted(t *testing.T) {
	clk := newP3Clock()
	f := p3NewFallback(2, 0, time.Minute, clk)
	keys := p3SameShardKeys(f, 2)
	p := p3TokenPolicy(4, 1) // scaled capacity 2, refill 0.5/s: full again in 2s

	if got := p3CountAllowed(t, f, keys[0], p, 1); got != 1 {
		t.Fatal("first request should pass")
	}
	if f.Len() != 1 {
		t.Fatalf("Len = %d, want 1", f.Len())
	}
	clk.Advance(2 * time.Minute)
	if got := p3CountAllowed(t, f, keys[1], p, 1); got != 1 {
		t.Fatal("second key should pass")
	}
	if f.Len() != 1 || f.Evictions() != 1 {
		t.Fatalf("Len=%d Evictions=%d, want 1 and 1 (idle key dropped)", f.Len(), f.Evictions())
	}
}

func TestLocalFallback_SlowRefillBucketIsNotEvictedEarly(t *testing.T) {
	clk := newP3Clock()
	f := p3NewFallback(2, 0, time.Minute, clk)
	keys := p3SameShardKeys(f, 2)
	p := p3TokenPolicy(4, p3NoRefill) // drained bucket needs hours to refill

	if got := p3CountAllowed(t, f, keys[0], p, 5); got != 2 {
		t.Fatalf("allowed %d, want 2", got)
	}
	clk.Advance(2 * time.Minute) // idle past TTL, but nowhere near full
	if got := p3CountAllowed(t, f, keys[1], p, 1); got != 1 {
		t.Fatal("second key should pass")
	}
	if f.Len() != 2 || f.Evictions() != 0 {
		t.Fatalf("Len=%d Evictions=%d, want 2 and 0 (drained bucket must be kept)", f.Len(), f.Evictions())
	}
	if got := p3CountAllowed(t, f, keys[0], p, 1); got != 0 {
		t.Fatal("drained key must still be rejected; eviction would leak quota")
	}
}

func TestLocalFallback_InvalidInput(t *testing.T) {
	f := p3NewFallback(2, 0, 0, newP3Clock())
	if _, err := f.Allow(context.Background(), "", p3TokenPolicy(10, 1)); !errors.Is(err, limiter.ErrInvalidPolicy) {
		t.Fatalf("empty key: err = %v, want ErrInvalidPolicy", err)
	}
	if _, err := f.Allow(context.Background(), "k", limiter.Policy{}); !errors.Is(err, limiter.ErrInvalidPolicy) {
		t.Fatalf("zero policy: err = %v, want ErrInvalidPolicy", err)
	}
}

func TestReplicasFromEnv(t *testing.T) {
	cases := []struct {
		raw  string
		want int
	}{
		{"3", 3}, {"16", 16}, {"", limiter.DefaultReplicas},
		{"abc", limiter.DefaultReplicas}, {"0", limiter.DefaultReplicas}, {"-4", limiter.DefaultReplicas},
	}
	for _, c := range cases {
		t.Setenv(limiter.ReplicasEnv, c.raw)
		if got := limiter.ReplicasFromEnv(); got != c.want {
			t.Fatalf("GATEWAY_REPLICAS=%q: got %d, want %d", c.raw, got, c.want)
		}
	}
}
