// Package telemetry records gateway counters and proxy overhead without locks.
package telemetry

import (
	"math"
	"slices"
	"sync/atomic"
	"time"
)

const (
	ringSize   = 1 << 14 // latency samples kept per node
	rpsSlots   = 16
	rpsSeconds = 5 // RPS is averaged over this many complete seconds
)

// Outcome classifies a finished request.
type Outcome int

const (
	// Allowed requests were forwarded upstream.
	Allowed Outcome = iota
	// RateLimited requests got a 429.
	RateLimited
	// LimiterError requests got a 503 because the limiter failed unexpectedly.
	LimiterError
	// ClientCanceled requests were abandoned before a decision.
	ClientCanceled
	// NoRoute requests matched no rule.
	NoRoute
)

// Collector is safe for concurrent use.
type Collector struct {
	now   func() time.Time
	start time.Time

	total, allowed, rateLimited, limiterErrors, canceled, noRoute atomic.Uint64
	upstreamErrors, serverErrors                                  atomic.Uint64

	next    atomic.Uint64
	ring    [ringSize]atomic.Int64 // overhead in ns, plus 1 so that 0 means empty
	buckets [rpsSlots]atomic.Uint64
}

// New returns a collector. now may be nil to use the wall clock.
func New(now func() time.Time) *Collector {
	if now == nil {
		now = time.Now
	}
	return &Collector{now: now, start: now()}
}

// Record counts one request. overhead is the time the gateway added, excluding
// the upstream call. It is ignored for cancelled requests.
func (c *Collector) Record(o Outcome, status int, overhead time.Duration) {
	c.total.Add(1)
	c.tick()
	switch o {
	case Allowed:
		c.allowed.Add(1)
	case RateLimited:
		c.rateLimited.Add(1)
	case LimiterError:
		c.limiterErrors.Add(1)
	case NoRoute:
		c.noRoute.Add(1)
	case ClientCanceled:
		c.canceled.Add(1)
		return
	}
	if status >= 500 {
		c.serverErrors.Add(1)
	}
	i := (c.next.Add(1) - 1) % ringSize
	c.ring[i].Store(int64(max(overhead, 0)) + 1)
}

// UpstreamError counts a failed upstream call (502).
func (c *Collector) UpstreamError() { c.upstreamErrors.Add(1) }

// Each bucket packs a second (high 32 bits) and its count (low 32 bits), so one
// compare-and-swap both resets a stale bucket and increments it.
func (c *Collector) tick() {
	sec := uint64(c.now().Unix())
	b := &c.buckets[sec%rpsSlots]
	for {
		old := b.Load()
		next := sec<<32 | 1
		if old>>32 == sec {
			next = old + 1
		}
		if b.CompareAndSwap(old, next) {
			return
		}
	}
}

// Latency holds proxy overhead percentiles in milliseconds.
type Latency struct {
	Samples int     `json:"samples"`
	P50     float64 `json:"p50"`
	P95     float64 `json:"p95"`
	P99     float64 `json:"p99"`
}

// Snapshot is a point-in-time view. Fields are read one by one, so under load
// they may differ from each other by a few requests.
type Snapshot struct {
	UptimeSeconds  float64 `json:"uptime_seconds"`
	RPS            float64 `json:"rps"`
	Total          uint64  `json:"total"`
	Allowed        uint64  `json:"allowed"`
	RateLimited    uint64  `json:"rate_limited"`
	ServerErrors   uint64  `json:"server_errors"`
	UpstreamErrors uint64  `json:"upstream_errors"`
	LimiterErrors  uint64  `json:"limiter_errors"`
	ClientCanceled uint64  `json:"client_canceled"`
	NoRoute        uint64  `json:"no_route"`
	Overhead       Latency `json:"overhead_ms"`
}

// Snapshot collects the current values.
func (c *Collector) Snapshot() Snapshot {
	now := c.now()
	return Snapshot{
		UptimeSeconds:  now.Sub(c.start).Seconds(),
		RPS:            c.rps(now),
		Total:          c.total.Load(),
		Allowed:        c.allowed.Load(),
		RateLimited:    c.rateLimited.Load(),
		ServerErrors:   c.serverErrors.Load(),
		UpstreamErrors: c.upstreamErrors.Load(),
		LimiterErrors:  c.limiterErrors.Load(),
		ClientCanceled: c.canceled.Load(),
		NoRoute:        c.noRoute.Load(),
		Overhead:       c.latency(),
	}
}

func (c *Collector) rps(now time.Time) float64 {
	sec := uint64(now.Unix())
	var sum uint64
	for i := range c.buckets {
		v := c.buckets[i].Load()
		if at := v >> 32; at < sec && at+rpsSeconds >= sec {
			sum += v & math.MaxUint32
		}
	}
	return float64(sum) / rpsSeconds
}

func (c *Collector) latency() Latency {
	samples := make([]int64, 0, ringSize)
	for i := range c.ring {
		if v := c.ring[i].Load(); v > 0 {
			samples = append(samples, v-1)
		}
	}
	if len(samples) == 0 {
		return Latency{}
	}
	slices.Sort(samples)
	// Nearest-rank percentile.
	at := func(p int) float64 {
		rank := (p*len(samples) + 99) / 100
		return float64(samples[rank-1]) / float64(time.Millisecond)
	}
	return Latency{Samples: len(samples), P50: at(50), P95: at(95), P99: at(99)}
}
