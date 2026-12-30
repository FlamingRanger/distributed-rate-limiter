package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/admin"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/config"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/telemetry"
)

type fakeSaver struct {
	err   error
	calls int
}

func (f *fakeSaver) Save(_ context.Context, next *config.RuleSet) (*config.RuleSet, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return &config.RuleSet{Version: next.Version + 1, Rules: next.Rules}, nil
}

const (
	search = "http://search:8081"
	core   = "http://core:8080"
)

func newAPI(t *testing.T, saver *fakeSaver, state limiter.State) http.Handler {
	t.Helper()
	store, err := config.NewStore(config.DefaultRuleSet(search, core))
	if err != nil {
		t.Fatal(err)
	}
	return admin.New(admin.Options{
		NodeID: "node-a", Store: store, Saver: saver, Collector: telemetry.New(nil),
		Stats: func() limiter.BreakerStats { return limiter.BreakerStats{State: state, Trips: 3} },
		Token: "secret", Upstreams: []string{search, core},
	})
}

func call(h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func rulesJSON(t *testing.T, upstream string) string {
	t.Helper()
	rs := config.DefaultRuleSet(upstream, core)
	b, err := json.Marshal(rs)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestGetRules(t *testing.T) {
	w := call(newAPI(t, &fakeSaver{}, limiter.StateClosed), "GET", "/admin/rules", "", "")
	rs, err := config.ParseRuleSet(w.Body.Bytes())
	if w.Code != 200 || err != nil || rs.Version != 1 || len(rs.Rules) != 3 {
		t.Fatalf("code=%d rules=%v err=%v", w.Code, rs, err)
	}
}

func TestPutRules(t *testing.T) {
	cases := []struct {
		name, token, body string
		saveErr           error
		want, wantSaves   int
	}{
		{"no token", "", rulesJSON(t, search), nil, 401, 0},
		{"wrong token", "nope", rulesJSON(t, search), nil, 401, 0},
		{"ok", "secret", rulesJSON(t, search), nil, 200, 1},
		{"bad json", "secret", "{", nil, 400, 0},
		{"unknown failure policy", "secret", strings.Replace(rulesJSON(t, search), "fail_open", "shrug", 1), nil, 400, 0},
		{"upstream not allowed", "secret", rulesJSON(t, "http://169.254.169.254"), nil, 400, 0},
		{"too large", "secret", strings.Repeat(" ", 70<<10), nil, 413, 0},
		{"conflict", "secret", rulesJSON(t, search), config.ErrVersionConflict, 409, 1},
		{"redis down", "secret", rulesJSON(t, search), errors.New("down"), 503, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			saver := &fakeSaver{err: tc.saveErr}
			w := call(newAPI(t, saver, limiter.StateClosed), "PUT", "/admin/rules", tc.token, tc.body)
			if w.Code != tc.want || saver.calls != tc.wantSaves {
				t.Fatalf("code=%d saves=%d body=%s", w.Code, saver.calls, w.Body)
			}
		})
	}
}

func TestMetricsShape(t *testing.T) {
	for state, health := range map[limiter.State]string{
		limiter.StateClosed:   "HEALTHY",
		limiter.StateOpen:     "DEGRADED - LOCAL FALLBACK",
		limiter.StateHalfOpen: "DEGRADED - LOCAL FALLBACK",
	} {
		w := call(newAPI(t, &fakeSaver{}, state), "GET", "/admin/metrics", "", "")
		var m map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &m); err != nil {
			t.Fatal(err)
		}
		if m["health"] != health || m["node_id"] != "node-a" {
			t.Errorf("state %v: %v", state, m)
		}
		for _, field := range []string{"rule_version", "breaker", "rps", "total", "allowed", "rate_limited", "server_errors", "overhead_ms"} {
			if _, ok := m[field]; !ok {
				t.Errorf("missing %q", field)
			}
		}
	}
}

func TestPrometheus(t *testing.T) {
	w := call(newAPI(t, &fakeSaver{}, limiter.StateOpen), "GET", "/metrics", "", "")
	for _, want := range []string{
		`gateway_requests_total{node="node-a"} 0`,
		`gateway_breaker_trips_total{node="node-a"} 3`,
		`gateway_breaker_degraded{node="node-a"} 1`,
		`gateway_proxy_overhead_seconds{node="node-a",quantile="0.99"} 0`,
	} {
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("missing %s", want)
		}
	}
}

func TestCORS(t *testing.T) {
	hits := 0
	h := admin.CORS([]string{"http://localhost:3000"}, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits++ }))
	do := func(method, origin string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/v1/search", nil)
		r.Header.Set("Origin", origin)
		if method == "OPTIONS" {
			r.Header.Set("Access-Control-Request-Method", "GET")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if w := do("OPTIONS", "http://localhost:3000"); w.Code != 204 || hits != 0 {
		t.Fatalf("preflight: code=%d hits=%d", w.Code, hits)
	}
	if got := do("GET", "http://localhost:3000").Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:3000" {
		t.Errorf("allow-origin = %q", got)
	}
	if got := do("GET", "http://evil.example").Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Errorf("foreign origin allowed: %q", got)
	}
}
