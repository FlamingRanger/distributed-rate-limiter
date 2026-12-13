package limiter

import (
	"context"
	"crypto/sha1" //nolint:gosec // Redis identifies scripts by SHA-1; not used for security.
	_ "embed"     // required for //go:embed
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/token_bucket.lua
var tokenBucketSrc string

//go:embed lua/sliding_window.lua
var slidingWindowSrc string

// DefaultRedisTimeout is the strict per-call budget from the design spec.
const DefaultRedisTimeout = 5 * time.Millisecond

type script struct {
	src string
	sha string
}

func newScript(src string) script {
	sum := sha1.Sum([]byte(src)) //nolint:gosec // see import comment
	return script{src: src, sha: hex.EncodeToString(sum[:])}
}

// RedisLimiter enforces limits with atomic server-side Lua scripts. It holds
// no mutable state, so one instance is safe for concurrent use by all request
// goroutines.
type RedisLimiter struct {
	client        redis.Scripter
	timeout       time.Duration
	tokenBucket   script
	slidingWindow script
}

var _ Limiter = (*RedisLimiter)(nil)

// NewRedisLimiter preloads both Lua scripts into Redis (SCRIPT LOAD) and
// verifies that Redis computed the same SHA-1 we expect. timeout bounds every
// Allow call; a value <= 0 selects DefaultRedisTimeout (5ms).
func NewRedisLimiter(ctx context.Context, client redis.Scripter, timeout time.Duration) (*RedisLimiter, error) {
	if timeout <= 0 {
		timeout = DefaultRedisTimeout
	}
	l := &RedisLimiter{
		client:        client,
		timeout:       timeout,
		tokenBucket:   newScript(tokenBucketSrc),
		slidingWindow: newScript(slidingWindowSrc),
	}
	for name, s := range map[string]script{"token_bucket": l.tokenBucket, "sliding_window": l.slidingWindow} {
		got, err := client.ScriptLoad(ctx, s.src).Result()
		if err != nil {
			return nil, fmt.Errorf("preload %s script: %w", name, err)
		}
		if got != s.sha {
			return nil, fmt.Errorf("preload %s script: sha mismatch (redis=%s local=%s)", name, got, s.sha)
		}
	}
	return l, nil
}

// Allow consumes one unit of quota for key. Any error (timeout, connection
// failure, bad reply) is returned unchanged in meaning so the circuit breaker
// in Phase 3 can count it and fall back.
func (l *RedisLimiter) Allow(ctx context.Context, key string, p Policy) (Decision, error) {
	if key == "" {
		return Decision{}, fmt.Errorf("%w: empty key", ErrInvalidPolicy)
	}
	if err := p.Validate(); err != nil {
		return Decision{}, err
	}

	ctx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()

	var (
		s    script
		args []interface{}
	)
	switch p.Algorithm {
	case TokenBucket:
		s = l.tokenBucket
		args = []interface{}{
			strconv.FormatInt(p.Limit, 10),
			strconv.FormatFloat(p.RefillPerSec/1000.0, 'f', -1, 64), // tokens per ms
			"1",
		}
	case SlidingWindow:
		s = l.slidingWindow
		args = []interface{}{
			strconv.FormatInt(p.Limit, 10),
			strconv.FormatInt(p.Window.Milliseconds(), 10),
		}
	}

	raw, err := l.eval(ctx, s, key, args)
	if err != nil {
		return Decision{}, fmt.Errorf("redis limiter: %w", err)
	}
	return parseDecision(raw, p.Limit)
}

// eval runs EVALSHA. If Redis has forgotten the script (restart, SCRIPT
// FLUSH, failover), it reloads the script and retries exactly once.
func (l *RedisLimiter) eval(ctx context.Context, s script, key string, args []interface{}) (interface{}, error) {
	res, err := l.client.EvalSha(ctx, s.sha, []string{key}, args...).Result()
	if err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT") {
		if _, lerr := l.client.ScriptLoad(ctx, s.src).Result(); lerr != nil {
			return nil, lerr
		}
		res, err = l.client.EvalSha(ctx, s.sha, []string{key}, args...).Result()
	}
	return res, err
}

func parseDecision(raw interface{}, limit int64) (Decision, error) {
	arr, ok := raw.([]interface{})
	if !ok || len(arr) != 4 {
		return Decision{}, fmt.Errorf("redis limiter: unexpected script reply %v", raw)
	}
	var v [4]int64
	for i, e := range arr {
		n, ok := e.(int64)
		if !ok {
			return Decision{}, fmt.Errorf("redis limiter: reply element %d has type %T, want int64", i, e)
		}
		v[i] = n
	}
	return Decision{
		Allowed:    v[0] == 1,
		Limit:      limit,
		Remaining:  v[1],
		RetryAfter: time.Duration(v[2]) * time.Millisecond,
		Reset:      time.Duration(v[3]) * time.Millisecond,
	}, nil
}
