package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/config"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/proxy"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/telemetry"
)

func upstream(t *testing.T, name string) string {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, name+":"+r.URL.Path)
	}))
	t.Cleanup(s.Close)
	return s.URL
}

// newTestGateway wires the real router, rules and in-memory limiter.
func newTestGateway(t *testing.T, search, core string) http.Handler {
	t.Helper()
	store, err := config.NewStore(config.DefaultRuleSet(search, core))
	if err != nil {
		t.Fatal(err)
	}
	ids, err := proxy.NewIdentifier("pro-key:pro", 1)
	if err != nil {
		t.Fatal(err)
	}
	gateway := proxy.NewHandler(proxy.Options{
		Store:      store,
		Limiter:    limiter.NewLocalFallback(limiter.LocalFallbackConfig{Replicas: 1}),
		Identifier: ids,
		Collector:  telemetry.New(nil),
		Transport:  proxy.NewTransport(),
	})
	adminAPI := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "admin")
	})
	return newRouter("gateway-test", nil, adminAPI, gateway)
}

func get(h http.Handler, path, apiKey string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("GET", path, nil)
	if apiKey != "" {
		r.Header.Set("X-API-Key", apiKey)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestRoutingAndNodeHeader(t *testing.T) {
	h := newTestGateway(t, upstream(t, "search"), upstream(t, "core"))
	for path, want := range map[string]string{
		"/v1/search":     "search:/v1/search",
		"/v1/data":       "core:/v1/data",
		"/healthz":       `{"status":"ok"}`,
		"/admin/metrics": "admin",
		"/metrics":       "admin",
	} {
		w := get(h, path, "")
		if w.Body.String() != want || w.Header().Get("X-Gateway-Node") != "gateway-test" {
			t.Errorf("%s: body=%q headers=%v", path, w.Body, w.Header())
		}
	}
}

func TestTiersHaveSeparateLimits(t *testing.T) {
	h := newTestGateway(t, upstream(t, "search"), upstream(t, "core"))
	for i := range 10 {
		if w := get(h, "/v1/search", ""); w.Code != 200 {
			t.Fatalf("anonymous request %d: %d", i, w.Code)
		}
	}
	if w := get(h, "/v1/search", ""); w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("11th anonymous request: %d %v", w.Code, w.Header())
	}
	w := get(h, "/v1/search", "pro-key")
	if w.Code != 200 || w.Header().Get("X-RateLimit-Limit") != "100" {
		t.Fatalf("pro request: %d %v", w.Code, w.Header())
	}
}

func TestBadGatewayWhenUpstreamDown(t *testing.T) {
	h := newTestGateway(t, "http://127.0.0.1:1", "http://127.0.0.1:1")
	if w := get(h, "/v1/data", ""); w.Code != 502 {
		t.Fatalf("code = %d", w.Code)
	}
}

func TestLazyLimiterNotReady(t *testing.T) {
	_, err := (&lazyLimiter{}).Allow(context.Background(), "k", limiter.Policy{})
	if !errors.Is(err, errNotReady) {
		t.Fatalf("err = %v", err)
	}
}
