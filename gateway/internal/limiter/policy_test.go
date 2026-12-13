package limiter_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
)

func TestPolicyValidate(t *testing.T) {
	tests := []struct {
		name    string
		policy  limiter.Policy
		wantErr bool
	}{
		{"token bucket ok", limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 100, RefillPerSec: 20}, false},
		{"sliding window ok", limiter.Policy{Algorithm: limiter.SlidingWindow, Limit: 60, Window: time.Minute}, false},
		{"zero limit", limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 0, RefillPerSec: 1}, true},
		{"negative limit", limiter.Policy{Algorithm: limiter.SlidingWindow, Limit: -5, Window: time.Second}, true},
		{"token bucket zero refill", limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 10, RefillPerSec: 0}, true},
		{"token bucket NaN refill", limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 10, RefillPerSec: math.NaN()}, true},
		{"token bucket Inf refill", limiter.Policy{Algorithm: limiter.TokenBucket, Limit: 10, RefillPerSec: math.Inf(1)}, true},
		{"sliding window zero window", limiter.Policy{Algorithm: limiter.SlidingWindow, Limit: 10}, true},
		{"sliding window sub-millisecond", limiter.Policy{Algorithm: limiter.SlidingWindow, Limit: 10, Window: time.Microsecond}, true},
		{"unknown algorithm", limiter.Policy{Algorithm: "leaky_bucket", Limit: 10}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.policy.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
			if err != nil && !errors.Is(err, limiter.ErrInvalidPolicy) {
				t.Fatalf("error %v does not wrap ErrInvalidPolicy", err)
			}
		})
	}
}
