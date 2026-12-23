// [FILE: gateway/internal/limiter/local_fallback.go]
package limiter

import (
	"container/list"
	"context"
	"fmt"
	"math"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// NumShards is the number of independent lock domains.
	NumShards = 64

	// DefaultReplicas is used when GATEWAY_REPLICAS is unset or invalid.
	DefaultReplicas = 2
	// DefaultMaxKeysPerShard bounds memory: 64 * 4096 = 262,144 tracked keys.
	DefaultMaxKeysPerShard = 4096
	// DefaultIdleTTL is how long a fully refilled bucket must sit unused
	// before it is dropped.
	DefaultIdleTTL = 10 * time.Minute

	// ReplicasEnv names the environment variable holding the gateway count.
	ReplicasEnv = "GATEWAY_REPLICAS"

	// evictScanPerCall bounds idle-eviction work done inside one Allow call.
	evictScanPerCall = 4
)

// ReplicasFromEnv returns GATEWAY_REPLICAS as a positive integer, or
// DefaultReplicas when it is unset, not a number, or < 1.
func ReplicasFromEnv() int {
	n, err := strconv.Atoi(os.Getenv(ReplicasEnv))
	if err != nil || n < 1 {
		return DefaultReplicas
	}
	return n
}

// LocalFallbackConfig configures a LocalFallback. Zero values select defaults.
type LocalFallbackConfig struct {
	// Replicas is N_Nodes: the number of gateway replicas sharing a global
	// limit. Each node enforces ceil(Limit / Replicas). Use ReplicasFromEnv().
	Replicas int
	// MaxKeysPerShard caps tracked keys per shard (LRU eviction beyond it).
	MaxKeysPerShard int
	// IdleTTL is the minimum idle time before a fully refilled bucket is dropped.
	IdleTTL time.Duration
	// Clock is injectable for tests. Nil means SystemClock.
	Clock Clock
}

type bucket struct {
	key      string
	tokens   float64
	capacity float64
	refill   float64 // tokens per second
	last     time.Time
}

type shard struct {
	mu    sync.RWMutex
	items map[string]*list.Element
	lru   *list.List // front = most recently used, back = least recently used
}

// LocalFallback is a node-local token bucket limiter split into 64 shards,
// each guarded by its own sync.RWMutex. It is used while Redis is unavailable.
//
// Quota scaling: every policy is divided by the replica count, so N nodes each
// enforcing ceil(Limit/N) allow roughly the global Limit in aggregate when
// traffic is spread evenly. Sliding-window policies are approximated as a
// token bucket with capacity Limit/N and refill Limit/Window/N.
//
// Memory is bounded two ways: idle buckets that are already full again are
// dropped losslessly after IdleTTL, and each shard evicts its least recently
// used key when it reaches MaxKeysPerShard (that second path can forget a
// partly drained bucket, which is the price of a hard memory bound).
type LocalFallback struct {
	replicas int
	maxKeys  int
	idleTTL  time.Duration
	clock    Clock

	shards    [NumShards]shard
	evictions atomic.Uint64
}

var _ Limiter = (*LocalFallback)(nil)

// NewLocalFallback builds a LocalFallback, applying defaults to zero fields.
func NewLocalFallback(cfg LocalFallbackConfig) *LocalFallback {
	f := &LocalFallback{
		replicas: cfg.Replicas,
		maxKeys:  cfg.MaxKeysPerShard,
		idleTTL:  cfg.IdleTTL,
		clock:    cfg.Clock,
	}
	if f.replicas < 1 {
		f.replicas = DefaultReplicas
	}
	if f.maxKeys < 1 {
		f.maxKeys = DefaultMaxKeysPerShard
	}
	if f.idleTTL <= 0 {
		f.idleTTL = DefaultIdleTTL
	}
	if f.clock == nil {
		f.clock = SystemClock()
	}
	for i := range f.shards {
		f.shards[i].items = make(map[string]*list.Element)
		f.shards[i].lru = list.New()
	}
	return f
}

// ShardFor returns the shard index (0..NumShards-1) for a key using FNV-1a.
func (f *LocalFallback) ShardFor(key string) int {
	h := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return int(h & (NumShards - 1))
}

// Replicas returns the replica count used to scale quotas.
func (f *LocalFallback) Replicas() int { return f.replicas }

// Len returns the total number of tracked keys across all shards.
func (f *LocalFallback) Len() int {
	total := 0
	for i := range f.shards {
		s := &f.shards[i]
		s.mu.RLock()
		total += len(s.items)
		s.mu.RUnlock()
	}
	return total
}

// ShardLens returns the number of tracked keys in each shard.
func (f *LocalFallback) ShardLens() []int {
	out := make([]int, NumShards)
	for i := range f.shards {
		s := &f.shards[i]
		s.mu.RLock()
		out[i] = len(s.items)
		s.mu.RUnlock()
	}
	return out
}

// Evictions returns how many keys have been dropped (idle or LRU) so far.
func (f *LocalFallback) Evictions() uint64 { return f.evictions.Load() }

// scale converts a global policy into this node's capacity and refill rate.
func (f *LocalFallback) scale(p Policy) (capacity, refill float64) {
	n := int64(f.replicas)
	capacity = float64((p.Limit + n - 1) / n) // ceil(Limit / n)
	perSec := p.RefillPerSec
	if p.Algorithm == SlidingWindow {
		perSec = float64(p.Limit) / p.Window.Seconds()
	}
	refill = perSec / float64(n)
	return capacity, refill
}

// Allow consumes one token from the node-local bucket for key.
// The returned Decision.Limit is the node-local (scaled) capacity, so the
// X-RateLimit-* headers stay self-consistent while degraded.
func (f *LocalFallback) Allow(_ context.Context, key string, p Policy) (Decision, error) {
	if key == "" {
		return Decision{}, fmt.Errorf("%w: empty key", ErrInvalidPolicy)
	}
	if err := p.Validate(); err != nil {
		return Decision{}, err
	}
	capacity, refill := f.scale(p)
	now := f.clock.Now()

	s := &f.shards[f.ShardFor(key)]
	s.mu.Lock()
	f.evictIdleLocked(s, now)
	b := f.touchLocked(s, key, capacity, refill, now)

	allowed := b.tokens >= 1
	var retry time.Duration
	if allowed {
		b.tokens--
	} else {
		retry = secondsToDuration((1 - b.tokens) / b.refill)
	}
	d := Decision{
		Allowed:    allowed,
		Limit:      int64(b.capacity),
		Remaining:  int64(math.Floor(b.tokens)),
		RetryAfter: retry,
		Reset:      secondsToDuration((b.capacity - b.tokens) / b.refill),
	}
	s.mu.Unlock()
	return d, nil
}

// touchLocked returns the bucket for key, refilled to now and marked most
// recently used, creating it (and evicting the LRU key if full) when absent.
// The caller must hold s.mu for writing.
func (f *LocalFallback) touchLocked(s *shard, key string, capacity, refill float64, now time.Time) *bucket {
	if el, ok := s.items[key]; ok {
		b := el.Value.(*bucket)
		if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
			b.tokens = math.Min(b.capacity, b.tokens+elapsed*b.refill)
		}
		// A hot-reloaded rule may have changed the policy; adopt it.
		b.capacity, b.refill, b.last = capacity, refill, now
		b.tokens = math.Min(b.tokens, capacity)
		s.lru.MoveToFront(el)
		return b
	}
	for len(s.items) >= f.maxKeys {
		f.removeLocked(s, s.lru.Back())
		f.evictions.Add(1)
	}
	b := &bucket{key: key, tokens: capacity, capacity: capacity, refill: refill, last: now}
	s.items[key] = s.lru.PushFront(b)
	return b
}

// evictIdleLocked drops up to evictScanPerCall idle, fully refilled buckets
// from the LRU tail. Dropping a full bucket is lossless: a fresh bucket starts
// full too. A tail entry that is idle but not yet full is kept.
func (f *LocalFallback) evictIdleLocked(s *shard, now time.Time) {
	for i := 0; i < evictScanPerCall; i++ {
		el := s.lru.Back()
		if el == nil {
			return
		}
		b := el.Value.(*bucket)
		idle := now.Sub(b.last)
		if idle < f.idleTTL {
			return
		}
		if b.tokens+idle.Seconds()*b.refill < b.capacity {
			return
		}
		f.removeLocked(s, el)
		f.evictions.Add(1)
	}
}

func (f *LocalFallback) removeLocked(s *shard, el *list.Element) {
	s.lru.Remove(el)
	delete(s.items, el.Value.(*bucket).key)
}

// secondsToDuration rounds up to whole milliseconds and clamps to int64 range.
func secondsToDuration(sec float64) time.Duration {
	ms := math.Ceil(sec * 1000)
	if ms < 0 {
		ms = 0
	}
	if ms > float64(math.MaxInt64/int64(time.Millisecond)) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(ms) * time.Millisecond
}
