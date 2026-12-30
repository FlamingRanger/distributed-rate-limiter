package config_test

import (
	"errors"
	"sync"
	"testing"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/config"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
)

const (
	searchURL = "http://search:8081"
	coreURL   = "http://core:8080"
)

func tokenRule(id, prefix, tier string) config.Rule {
	return config.Rule{
		ID: id, Match: config.Match{RoutePrefix: prefix, Tier: tier},
		Algorithm: limiter.TokenBucket, Capacity: 10, RefillRatePerSec: 1, Upstream: coreURL,
	}
}

func TestRuleSetValidate(t *testing.T) {
	mutate := func(f func(*config.Rule)) []config.Rule {
		r := tokenRule("a", "/", "anonymous")
		f(&r)
		return []config.Rule{r}
	}
	cases := []struct {
		name  string
		rules []config.Rule
		ok    bool
	}{
		{"valid", mutate(func(*config.Rule) {}), true},
		{"empty set", nil, false},
		{"missing id", mutate(func(r *config.Rule) { r.ID = "" }), false},
		{"relative prefix", mutate(func(r *config.Rule) { r.Match.RoutePrefix = "v1" }), false},
		{"missing tier", mutate(func(r *config.Rule) { r.Match.Tier = "" }), false},
		{"unknown algorithm", mutate(func(r *config.Rule) { r.Algorithm = "leaky" }), false},
		{"zero capacity", mutate(func(r *config.Rule) { r.Capacity = 0 }), false},
		{"zero refill", mutate(func(r *config.Rule) { r.RefillRatePerSec = 0 }), false},
		{"refill too slow", mutate(func(r *config.Rule) { r.RefillRatePerSec = 1e-12 }), false},
		{"mixed fields", mutate(func(r *config.Rule) { r.Limit = 5 }), false},
		{"bad failure policy", mutate(func(r *config.Rule) { r.FailurePolicy = "shrug" }), false},
		{"ftp upstream", mutate(func(r *config.Rule) { r.Upstream = "ftp://x" }), false},
		{"upstream without host", mutate(func(r *config.Rule) { r.Upstream = "http://" }), false},
		{"duplicate id", []config.Rule{tokenRule("a", "/", "anonymous"), tokenRule("a", "/b", "anonymous")}, false},
		{"duplicate match", []config.Rule{tokenRule("a", "/", "anonymous"), tokenRule("b", "/", "anonymous")}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := (&config.RuleSet{Rules: tc.rules}).Validate()
			if tc.ok && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.ok && !errors.Is(err, config.ErrInvalidRules) {
				t.Fatalf("want ErrInvalidRules, got %v", err)
			}
		})
	}
}

func TestParseRuleSetRejectsUnknownFields(t *testing.T) {
	if _, err := config.ParseRuleSet([]byte(`{"version":1,"rulez":[]}`)); err == nil {
		t.Fatal("want error for unknown field")
	}
}

func TestDefaultRuleSetIsValid(t *testing.T) {
	if err := config.DefaultRuleSet(searchURL, coreURL).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestFind(t *testing.T) {
	store, err := config.NewStore(&config.RuleSet{Version: 1, Rules: []config.Rule{
		tokenRule("root", "/", "anonymous"),
		tokenRule("search-any", "/v1/search", "*"),
		tokenRule("search-pro", "/v1/search", "pro"),
		tokenRule("deep", "/v1/search/images", "anonymous"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct{ path, tier, want string }{
		{"/v1/search", "pro", "search-pro"},
		{"/v1/search", "anonymous", "search-any"},
		{"/v1/search/images/1", "anonymous", "deep"},
		{"/v1/searching", "anonymous", "root"},
		{"/v1/data", "pro", "root"}, // falls back to the anonymous rule
	}
	for _, tc := range cases {
		r, ok := store.Load().Find(tc.path, tc.tier)
		if !ok || r.ID != tc.want {
			t.Errorf("Find(%q, %q) = %v, want %s", tc.path, tc.tier, r, tc.want)
		}
	}
}

func TestStoreSwapOnlyNewer(t *testing.T) {
	store, _ := config.NewStore(config.DefaultRuleSet(searchURL, coreURL))
	next := config.DefaultRuleSet(searchURL, coreURL)
	if ok, _ := store.Swap(next); ok {
		t.Fatal("same version must not swap")
	}
	next.Version = 2
	if ok, err := store.Swap(next); !ok || err != nil {
		t.Fatalf("newer version must swap: %v %v", ok, err)
	}
	if ok, err := store.Swap(&config.RuleSet{Version: 3}); ok || err == nil {
		t.Fatal("invalid set must be rejected")
	}
	if store.Load().Version != 2 {
		t.Fatalf("version = %d, want 2", store.Load().Version)
	}
}

func TestStoreConcurrentReadersAndWriter(t *testing.T) {
	store, _ := config.NewStore(config.DefaultRuleSet(searchURL, coreURL))
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			last := int64(0)
			for range 2000 {
				rs := store.Load()
				if rs.Version < last {
					t.Error("version went backwards")
					return
				}
				last = rs.Version
				if _, ok := rs.Find("/v1/search", "pro"); !ok {
					t.Error("rule disappeared")
					return
				}
			}
		})
	}
	wg.Go(func() {
		for v := int64(2); v <= 200; v++ {
			next := config.DefaultRuleSet(searchURL, coreURL)
			next.Version = v
			if _, err := store.Swap(next); err != nil {
				t.Error(err)
			}
		}
	})
	wg.Wait()
}
