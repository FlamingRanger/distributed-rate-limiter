package telemetry_test

import (
	"sync"
	"testing"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/telemetry"
)

func TestPercentiles(t *testing.T) {
	c := telemetry.New(nil)
	for i := 1; i <= 100; i++ {
		c.Record(telemetry.Allowed, 200, time.Duration(i)*time.Millisecond)
	}
	got := c.Snapshot().Overhead
	want := telemetry.Latency{Samples: 100, P50: 50, P95: 95, P99: 99}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestRPSCountsCompleteSeconds(t *testing.T) {
	now := time.Unix(1000, 0)
	c := telemetry.New(func() time.Time { return now })
	for range 50 {
		c.Record(telemetry.Allowed, 200, time.Millisecond)
	}
	now = now.Add(time.Second)
	if got := c.Snapshot().RPS; got != 10 {
		t.Fatalf("rps = %v, want 10", got)
	}
	now = now.Add(time.Minute)
	if got := c.Snapshot().RPS; got != 0 {
		t.Fatalf("rps = %v, want 0", got)
	}
}

func TestConcurrentCounters(t *testing.T) {
	c := telemetry.New(nil)
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			defer func() { _ = c.Snapshot() }() // readers race with writers
			for range 200 {
				c.Record(telemetry.Allowed, 200, time.Millisecond)
				c.Record(telemetry.RateLimited, 429, time.Millisecond)
				c.Record(telemetry.ClientCanceled, 0, 0)
				c.UpstreamError()
			}
		})
	}
	wg.Wait()
	s := c.Snapshot()
	if s.Total != 30000 || s.Allowed != 10000 || s.RateLimited != 10000 ||
		s.ClientCanceled != 10000 || s.UpstreamErrors != 10000 {
		t.Fatalf("unexpected snapshot: %+v", s)
	}
}
