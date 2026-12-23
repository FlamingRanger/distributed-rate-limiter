// [FILE: gateway/internal/limiter/failure_policy.go]
package limiter

import "fmt"

// FailurePolicy says what the limiter does when Redis is unavailable.
type FailurePolicy string

const (
	// FallbackLocal enforces a node-local quota (global limit divided by the
	// number of gateway replicas). This is the default (the zero value).
	FallbackLocal FailurePolicy = "fallback_local"
	// FailOpen allows every request while Redis is unavailable.
	FailOpen FailurePolicy = "fail_open"
)

// Validate accepts the empty string (meaning FallbackLocal), FallbackLocal and
// FailOpen. Anything else wraps ErrInvalidPolicy.
func (f FailurePolicy) Validate() error {
	switch f {
	case "", FallbackLocal, FailOpen:
		return nil
	default:
		return fmt.Errorf("%w: unknown failure policy %q", ErrInvalidPolicy, string(f))
	}
}
