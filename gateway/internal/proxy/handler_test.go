package proxy_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/config"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/proxy"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/telemetry"
)

type fakeLimiter struct {
	decision limiter.Decision
	err      error
	key      string
	policy   limiter.Policy
}

func (f *fakeLimiter) Allow(_ context.Context, key string, p limiter.Policy) (limiter.Decision, error) {
	f.key, f.policy = key, p
	return f.decision, f.err
}

type fixture struct {
	handler   *proxy.Handler
	collector *telemetry.Collector
	hits      atomic.Int64
	lastXFF   atomic.Value
}

func newFixture(t *testing.T, lim limiter.Limiter, failure limiter.FailurePolicy, upstreamURL string) *fixture {
	t.Helper()
	f := &fixture{collector: telemetry.New(nil)}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.hits.Add(1)
		f.lastXFF.Store(r.Header.Get("X-Forwarded-For"))
		w.Header().Set("X-RateLimit-Limit", "999") // must be stripped
	}))
	t.Cleanup(up.Close)
	if upstreamURL == "" {
		upstreamURL = up.URL
	}
	store, err := config.NewStore(&config.RuleSet{Version: 1, Rules: []config.Rule{{
		ID: "r", Match: config.Match{RoutePrefix: "/v1", Tier: "anonymous"},
		Algorithm: limiter.TokenBucket, Capacity: 10, RefillRatePerSec: 1,
		FailurePolicy: failure, Upstream: upstreamURL,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	ids, _ := proxy.NewIdentifier("", 1)
	f.handler = proxy.NewHandler(proxy.Options{
		Store: store, Limiter: lim, Identifier: ids,
		Collector: f.collector, Transport: proxy.NewTransport(),
	})
	return f
}

func (f *fixture) do(r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	return w
}

func get(path string) *http.Request { return httptest.NewRequest("GET", path, nil) }

func wantHeader(t *testing.T, w *httptest.ResponseRecorder, name, want string) {
	t.Helper()
	if got := w.Header().Values(name); len(got) != 1 || got[0] != want {
		t.Errorf("%s = %q, want [%q]", name, got, want)
	}
}

func TestAllowed(t *testing.T) {
	lim := &fakeLimiter{decision: limiter.Decision{Allowed: true, Limit: 10, Remaining: 9, Reset: 1500 * time.Millisecond}}
	f := newFixture(t, lim, limiter.FailOpen, "")
	r := get("/v1/data")
	r.Header.Set("X-Forwarded-For", "203.0.113.7")
	w := f.do(r)
	if w.Code != 200 || f.hits.Load() != 1 {
		t.Fatalf("code=%d hits=%d", w.Code, f.hits.Load())
	}
	wantHeader(t, w, "X-RateLimit-Limit", "10")
	wantHeader(t, w, "X-RateLimit-Remaining", "9")
	wantHeader(t, w, "X-RateLimit-Reset", "2")
	if lim.key != "rl:token_bucket:anonymous:ip:203.0.113.7:/v1" {
		t.Errorf("key = %q", lim.key)
	}
	if lim.policy.OnFailure != limiter.FailOpen || lim.policy.Limit != 10 {
		t.Errorf("policy = %+v", lim.policy)
	}
	if xff := f.lastXFF.Load(); xff != "203.0.113.7, 192.0.2.1" {
		t.Errorf("upstream saw XFF %q", xff)
	}
	if s := f.collector.Snapshot(); s.Allowed != 1 || s.Overhead.Samples != 1 {
		t.Errorf("snapshot = %+v", s)
	}
}

func TestRateLimited(t *testing.T) {
	lim := &fakeLimiter{decision: limiter.Decision{Limit: 10, RetryAfter: 1200 * time.Millisecond, Reset: 9 * time.Second}}
	f := newFixture(t, lim, "", "")
	w := f.do(get("/v1/data"))
	if w.Code != 429 || f.hits.Load() != 0 {
		t.Fatalf("code=%d hits=%d", w.Code, f.hits.Load())
	}
	wantHeader(t, w, "Retry-After", "2")
	wantHeader(t, w, "X-RateLimit-Limit", "10")
	wantHeader(t, w, "X-RateLimit-Remaining", "0")
	wantHeader(t, w, "X-RateLimit-Reset", "9")
	if !strings.Contains(w.Body.String(), `"rate_limited"`) {
		t.Errorf("body = %s", w.Body)
	}
}

func TestClientCanceled(t *testing.T) {
	lim := &fakeLimiter{err: errors.Join(errors.New("breaker"), context.Canceled)}
	f := newFixture(t, lim, "", "")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := f.do(get("/v1/data").WithContext(ctx))
	if w.Body.Len() != 0 || len(w.Header()) != 0 || f.hits.Load() != 0 {
		t.Fatalf("wrote a response: headers=%v body=%s", w.Header(), w.Body)
	}
	if s := f.collector.Snapshot(); s.ClientCanceled != 1 || s.RateLimited != 0 {
		t.Errorf("snapshot = %+v", s)
	}
}

func TestLimiterError(t *testing.T) {
	closed := newFixture(t, &fakeLimiter{err: errors.New("boom")}, limiter.FallbackLocal, "")
	w := closed.do(get("/v1/data"))
	if w.Code != 503 || closed.hits.Load() != 0 {
		t.Fatalf("fallback_local: code=%d hits=%d", w.Code, closed.hits.Load())
	}
	wantHeader(t, w, "Retry-After", "1")

	open := newFixture(t, &fakeLimiter{err: errors.New("boom")}, limiter.FailOpen, "")
	if w := open.do(get("/v1/data")); w.Code != 200 || open.hits.Load() != 1 {
		t.Fatalf("fail_open: code=%d hits=%d", w.Code, open.hits.Load())
	}
}

func TestNoRouteAndDirtyPath(t *testing.T) {
	f := newFixture(t, &fakeLimiter{}, "", "")
	if w := f.do(get("/other")); w.Code != 404 {
		t.Errorf("no route: %d", w.Code)
	}
	if w := f.do(get("/v1/a/../b")); w.Code != 400 {
		t.Errorf("dirty path: %d", w.Code)
	}
}

func TestUpstreamDown(t *testing.T) {
	lim := &fakeLimiter{decision: limiter.Decision{Allowed: true, Limit: 10, Remaining: 9}}
	f := newFixture(t, lim, "", "http://127.0.0.1:1")
	w := f.do(get("/v1/data"))
	if w.Code != 502 {
		t.Fatalf("code = %d", w.Code)
	}
	if s := f.collector.Snapshot(); s.UpstreamErrors != 1 || s.ServerErrors != 1 {
		t.Errorf("snapshot = %+v", s)
	}
}
