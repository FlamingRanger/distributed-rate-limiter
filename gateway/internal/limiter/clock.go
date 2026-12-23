// [FILE: gateway/internal/limiter/clock.go]
package limiter

import "time"

// Clock abstracts time so the circuit breaker and the local fallback can be
// tested without sleeping. Production code uses SystemClock.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// SystemClock returns a Clock backed by time.Now.
func SystemClock() Clock { return systemClock{} }
