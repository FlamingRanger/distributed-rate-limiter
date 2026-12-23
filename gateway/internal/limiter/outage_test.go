// [FILE: gateway/internal/limiter/outage_test.go]
package limiter_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
	"github.com/redis/go-redis/v9"
)

// TestOutage_DockerPauseRedis freezes the compose Redis container with
// `docker pause`, proves traffic keeps flowing through the fallback, then
// unpauses and proves the breaker recovers on its own.
//
// Run with: make outage   (needs `make redis-up` first)
func TestOutage_DockerPauseRedis(t *testing.T) {
	if os.Getenv("OUTAGE_TEST") != "1" {
		t.Skip("set OUTAGE_TEST=1 (or run `make outage`) to pause the compose Redis container")
	}
	if os.Getenv("REDIS_ADDR") != "" {
		t.Skip("REDIS_ADDR is set; this test only pauses the compose redis container")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not found in PATH")
	}
	admin := newClient(t) // skips when Redis is unreachable; used for cleanup

	idOut, err := exec.Command("docker", "ps", "-q",
		"--filter", "label=com.docker.compose.project=distributed-rate-limiter",
		"--filter", "label=com.docker.compose.service=redis").Output()
	if err != nil {
		t.Skipf("docker ps failed: %v", err)
	}
	id := strings.TrimSpace(string(idOut))
	if i := strings.IndexByte(id, '\n'); i >= 0 {
		id = id[:i]
	}
	if id == "" {
		t.Skip("compose redis container not found; run `make redis-up`")
	}

	prefix := fmt.Sprintf("rl:test:outage:%d", time.Now().UnixNano())
	t.Cleanup(func() { // runs after unpause (cleanups run last-in, first-out)
		ctx := context.Background()
		if keys, err := admin.Keys(ctx, prefix+"*").Result(); err == nil && len(keys) > 0 {
			admin.Del(ctx, keys...)
		}
	})

	fast := redis.NewClient(&redis.Options{
		Addr:         redisAddr(),
		PoolSize:     20,
		DialTimeout:  100 * time.Millisecond,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
		MaxRetries:   -1, // fail fast; the breaker, not the client, handles outages
	})
	t.Cleanup(func() { _ = fast.Close() })

	ctx := context.Background()
	redisLim, err := limiter.NewRedisLimiter(ctx, fast, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewRedisLimiter: %v", err)
	}
	fb := limiter.NewLocalFallback(limiter.LocalFallbackConfig{Replicas: 2})
	br, err := limiter.NewBreaker(redisLim, fb, limiter.BreakerConfig{OpenDuration: time.Second})
	if err != nil {
		t.Fatalf("NewBreaker: %v", err)
	}
	p := p3TokenPolicy(20, p3NoRefill)

	// Phase 1: healthy.
	for i := 0; i < 3; i++ {
		d, err := br.Allow(ctx, prefix+":healthy", p)
		if err != nil || !d.Allowed {
			t.Fatalf("healthy request %d: d=%+v err=%v", i, d, err)
		}
	}
	if s := br.Stats(); s.State != limiter.StateClosed || s.LocalServed != 0 {
		t.Fatalf("healthy stats = %+v, want closed and no fallback", s)
	}

	// Phase 2: outage.
	if out, err := exec.Command("docker", "pause", id).CombinedOutput(); err != nil {
		t.Fatalf("docker pause: %v\n%s", err, out)
	}
	paused := true
	unpause := func() {
		if !paused {
			return
		}
		paused = false
		if out, err := exec.Command("docker", "unpause", id).CombinedOutput(); err != nil {
			t.Logf("docker unpause failed (run `docker unpause %s` manually): %v\n%s", id, err, out)
		}
	}
	t.Cleanup(unpause)

	for i := 0; i < 10 && br.State() != limiter.StateOpen; i++ {
		if _, err := br.Allow(ctx, fmt.Sprintf("%s:trip:%d", prefix, i), p); err != nil {
			t.Fatalf("request %d during outage returned an error (%v); want graceful fallback", i, err)
		}
	}
	if br.State() != limiter.StateOpen {
		t.Fatalf("state = %v after repeated timeouts, want open", br.State())
	}

	allowed := 0
	var worst time.Duration
	for i := 0; i < 30; i++ {
		start := time.Now()
		d, err := br.Allow(ctx, prefix+":fallback", p)
		if el := time.Since(start); el > worst {
			worst = el
		}
		if err != nil {
			t.Fatalf("open-state request %d: %v", i, err)
		}
		if d.Allowed {
			allowed++
		}
	}
	if allowed != 10 {
		t.Fatalf("allowed %d while degraded, want scaled quota ceil(20/2) = 10", allowed)
	}
	if worst > 50*time.Millisecond {
		t.Fatalf("slowest open-state request took %v; open state must not wait on Redis", worst)
	}
	if s := br.Stats(); !s.Degraded() || s.Trips < 1 || s.LocalServed < 35 {
		t.Fatalf("outage stats = %+v, want degraded, Trips>=1, LocalServed>=35", s)
	}

	// Phase 3: recovery.
	unpause()
	deadline := time.Now().Add(10 * time.Second)
	for br.State() != limiter.StateClosed && time.Now().Before(deadline) {
		if _, err := br.Allow(ctx, prefix+":recover", p); err != nil {
			t.Fatalf("request during recovery: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if br.State() != limiter.StateClosed {
		t.Fatalf("breaker still %v 10s after unpause, want closed", br.State())
	}
	d, err := br.Allow(ctx, prefix+":recover:after", p)
	if err != nil || !d.Allowed {
		t.Fatalf("after recovery: d=%+v err=%v", d, err)
	}
	t.Logf("final stats: %+v", br.Stats())
}
