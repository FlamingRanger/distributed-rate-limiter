// Package config holds the dynamic rate-limit rules and keeps them in sync
// with Redis.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
)

const (
	// TierAnonymous is the tier of any request without a recognised credential.
	TierAnonymous = "anonymous"
	// TierAny in a rule matches every tier.
	TierAny = "*"

	maxRules       = 100
	maxLimit       = 1_000_000_000
	maxHorizonSecs = 30 * 24 * 60 * 60 // 30 days
)

// ErrInvalidRules is returned (wrapped) when a rule set fails validation.
var ErrInvalidRules = errors.New("invalid rules")

// Match selects the requests a rule applies to.
type Match struct {
	RoutePrefix string `json:"route_prefix"`
	Tier        string `json:"tier"`
}

// Rule is one rate-limit policy, in the JSON shape stored in gateway:rules.
type Rule struct {
	ID               string                `json:"id"`
	Match            Match                 `json:"match"`
	Algorithm        limiter.Algorithm     `json:"algorithm"`
	Capacity         int64                 `json:"capacity,omitempty"`
	RefillRatePerSec float64               `json:"refill_rate_per_sec,omitempty"`
	Limit            int64                 `json:"limit,omitempty"`
	WindowSec        int64                 `json:"window_sec,omitempty"`
	FailurePolicy    limiter.FailurePolicy `json:"failure_policy,omitempty"`
	Upstream         string                `json:"upstream"`
}

// Policy maps the rule onto the limiter's contract.
func (r Rule) Policy() limiter.Policy {
	p := limiter.Policy{Algorithm: r.Algorithm, OnFailure: r.FailurePolicy}
	switch r.Algorithm {
	case limiter.TokenBucket:
		p.Limit = r.Capacity
		p.RefillPerSec = r.RefillRatePerSec
	case limiter.SlidingWindow:
		p.Limit = r.Limit
		p.Window = time.Duration(r.WindowSec) * time.Second
	}
	return p
}

// RuleSet is a versioned list of rules. Treat it as immutable once stored.
type RuleSet struct {
	Version int64  `json:"version"`
	Rules   []Rule `json:"rules"`
}

// ParseRuleSet decodes JSON strictly (unknown fields are errors) and validates
// it.
func ParseRuleSet(data []byte) (*RuleSet, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var rs RuleSet
	if err := dec.Decode(&rs); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRules, err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: unexpected data after the JSON object", ErrInvalidRules)
	}
	if err := rs.Validate(); err != nil {
		return nil, err
	}
	return &rs, nil
}

// Validate checks every rule. A rule set is accepted or rejected as a whole.
func (rs *RuleSet) Validate() error {
	if rs.Version < 0 {
		return fmt.Errorf("%w: version must be >= 0", ErrInvalidRules)
	}
	if len(rs.Rules) == 0 || len(rs.Rules) > maxRules {
		return fmt.Errorf("%w: need between 1 and %d rules, got %d", ErrInvalidRules, maxRules, len(rs.Rules))
	}
	ids := make(map[string]bool, len(rs.Rules))
	matches := make(map[Match]bool, len(rs.Rules))
	for i, r := range rs.Rules {
		if err := r.validate(); err != nil {
			return fmt.Errorf("%w: rule %d (%q): %w", ErrInvalidRules, i, r.ID, err)
		}
		if ids[r.ID] {
			return fmt.Errorf("%w: duplicate rule id %q", ErrInvalidRules, r.ID)
		}
		if matches[r.Match] {
			return fmt.Errorf("%w: two rules match route %q and tier %q", ErrInvalidRules, r.Match.RoutePrefix, r.Match.Tier)
		}
		ids[r.ID] = true
		matches[r.Match] = true
	}
	return nil
}

func (r Rule) validate() error {
	if strings.TrimSpace(r.ID) == "" {
		return errors.New("id is required")
	}
	if !strings.HasPrefix(r.Match.RoutePrefix, "/") {
		return errors.New("match.route_prefix must start with /")
	}
	if strings.TrimSpace(r.Match.Tier) == "" {
		return errors.New("match.tier is required")
	}
	switch r.Algorithm {
	case limiter.TokenBucket:
		if r.Limit != 0 || r.WindowSec != 0 {
			return errors.New("token_bucket uses capacity and refill_rate_per_sec, not limit or window_sec")
		}
	case limiter.SlidingWindow:
		if r.Capacity != 0 || r.RefillRatePerSec != 0 {
			return errors.New("sliding_window uses limit and window_sec, not capacity or refill_rate_per_sec")
		}
		if r.WindowSec < 1 || r.WindowSec > maxHorizonSecs {
			return fmt.Errorf("window_sec must be between 1 and %d", maxHorizonSecs)
		}
	}
	p := r.Policy()
	if err := p.Validate(); err != nil {
		return err
	}
	if err := r.FailurePolicy.Validate(); err != nil {
		return err
	}
	if p.Limit > maxLimit {
		return fmt.Errorf("capacity/limit must be <= %d", maxLimit)
	}
	// A near-zero refill rate would give Redis an EXPIRE it rejects, which the
	// breaker would then count as a Redis failure.
	if p.Algorithm == limiter.TokenBucket && float64(p.Limit)/p.RefillPerSec > maxHorizonSecs {
		return errors.New("capacity / refill_rate_per_sec must be at most 30 days")
	}
	u, err := url.Parse(r.Upstream)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return fmt.Errorf("upstream %q must be an http(s) URL without credentials", r.Upstream)
	}
	return nil
}

// DefaultRuleSet is used until Redis has rules of its own.
func DefaultRuleSet(searchURL, coreURL string) *RuleSet {
	return &RuleSet{
		Version: 1,
		Rules: []Rule{
			{
				ID:        "pro-search-burst",
				Match:     Match{RoutePrefix: "/v1/search", Tier: "pro"},
				Algorithm: limiter.TokenBucket, Capacity: 100, RefillRatePerSec: 20,
				FailurePolicy: limiter.FallbackLocal, Upstream: searchURL,
			},
			{
				ID:        "anon-search-burst",
				Match:     Match{RoutePrefix: "/v1/search", Tier: TierAnonymous},
				Algorithm: limiter.TokenBucket, Capacity: 10, RefillRatePerSec: 1,
				FailurePolicy: limiter.FallbackLocal, Upstream: searchURL,
			},
			{
				ID:        "default-ip-limit",
				Match:     Match{RoutePrefix: "/", Tier: TierAnonymous},
				Algorithm: limiter.SlidingWindow, Limit: 60, WindowSec: 60,
				FailurePolicy: limiter.FailOpen, Upstream: coreURL,
			},
		},
	}
}

// Store gives the hot path lock-free reads of the current rule set.
type Store struct {
	current atomic.Pointer[RuleSet]
}

// NewStore returns a store holding a private copy of initial.
func NewStore(initial *RuleSet) (*Store, error) {
	if err := initial.Validate(); err != nil {
		return nil, err
	}
	s := &Store{}
	s.current.Store(compile(initial))
	return s, nil
}

// Load returns the current rule set. Callers must not modify it.
func (s *Store) Load() *RuleSet { return s.current.Load() }

// Swap installs next if it is valid and strictly newer than the current set.
func (s *Store) Swap(next *RuleSet) (bool, error) {
	if err := next.Validate(); err != nil {
		return false, err
	}
	compiled := compile(next)
	for {
		old := s.current.Load()
		if compiled.Version <= old.Version {
			return false, nil
		}
		if s.current.CompareAndSwap(old, compiled) {
			return true, nil
		}
	}
}

// compile copies rs and orders it so the first match is the best one: longest
// prefix first, and for equal prefixes a named tier before "*".
func compile(rs *RuleSet) *RuleSet {
	out := &RuleSet{Version: rs.Version, Rules: slices.Clone(rs.Rules)}
	slices.SortStableFunc(out.Rules, func(a, b Rule) int {
		if d := len(b.Match.RoutePrefix) - len(a.Match.RoutePrefix); d != 0 {
			return d
		}
		switch {
		case a.Match.Tier == TierAny && b.Match.Tier != TierAny:
			return 1
		case b.Match.Tier == TierAny && a.Match.Tier != TierAny:
			return -1
		}
		return 0
	})
	return out
}

// Find returns the rule for a path and tier. A tier with no rule of its own for
// the path gets the anonymous rule. It must be called on a set from a Store.
// The returned pointer refers into the immutable set.
func (rs *RuleSet) Find(path, tier string) (*Rule, bool) {
	if r, ok := rs.find(path, tier); ok {
		return r, true
	}
	if tier != TierAnonymous {
		return rs.find(path, TierAnonymous)
	}
	return nil, false
}

func (rs *RuleSet) find(path, tier string) (*Rule, bool) {
	for i := range rs.Rules {
		r := &rs.Rules[i]
		if (r.Match.Tier == tier || r.Match.Tier == TierAny) && hasPathPrefix(path, r.Match.RoutePrefix) {
			return r, true
		}
	}
	return nil, false
}

// hasPathPrefix matches on whole segments: /v1/search does not match
// /v1/searching.
func hasPathPrefix(path, prefix string) bool {
	if !strings.HasPrefix(path, prefix) {
		return false
	}
	return len(path) == len(prefix) || strings.HasSuffix(prefix, "/") || path[len(prefix)] == '/'
}
