// Package admin is the control plane: rules, metrics and CORS.
package admin

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/config"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/telemetry"
)

const maxBodyBytes = 64 << 10

// RuleSaver persists and publishes a new rule set.
type RuleSaver interface {
	Save(ctx context.Context, next *config.RuleSet) (*config.RuleSet, error)
}

// Options configures the admin API.
type Options struct {
	NodeID    string
	Store     *config.Store
	Saver     RuleSaver
	Collector *telemetry.Collector
	Stats     func() limiter.BreakerStats
	// Token, when set, is required as a bearer token to change rules.
	Token string
	// Upstreams lists the only upstream URLs a PUT may use.
	Upstreams []string
}

// BreakerView is the JSON form of the breaker's statistics.
type BreakerView struct {
	State          string `json:"state"`
	Degraded       bool   `json:"degraded"`
	Trips          uint64 `json:"trips"`
	RedisErrors    uint64 `json:"redis_errors"`
	LocalServed    uint64 `json:"local_served"`
	FailOpenServed uint64 `json:"fail_open_served"`
}

// Metrics is the body of GET /admin/metrics. It describes one node only.
type Metrics struct {
	NodeID      string      `json:"node_id"`
	RuleVersion int64       `json:"rule_version"`
	Health      string      `json:"health"`
	Breaker     BreakerView `json:"breaker"`
	telemetry.Snapshot
}

type handler struct{ o Options }

// New returns a handler for /admin/rules, /admin/metrics and /metrics.
func New(o Options) http.Handler {
	h := &handler{o}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /admin/rules", h.getRules)
	mux.HandleFunc("PUT /admin/rules", h.putRules)
	mux.HandleFunc("GET /admin/metrics", h.getMetrics)
	mux.HandleFunc("GET /metrics", h.prometheus)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"error": code, "message": message})
}

func (h *handler) getRules(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.o.Store.Load())
}

func (h *handler) authorized(r *http.Request) bool {
	if h.o.Token == "" {
		return true
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	// Comparing digests keeps the comparison constant time for any length.
	got, want := sha256.Sum256([]byte(token)), sha256.Sum256([]byte(h.o.Token))
	return ok && subtle.ConstantTimeCompare(got[:], want[:]) == 1
}

func (h *handler) putRules(w http.ResponseWriter, r *http.Request) {
	if !h.authorized(r) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, http.StatusUnauthorized, "unauthorized", "a valid admin token is required")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "rules must be under 64 KB")
		return
	}
	next, err := config.ParseRuleSet(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_rules", err.Error())
		return
	}
	// Without this, anyone who can write rules could point the gateway at any
	// address it can reach.
	for _, rule := range next.Rules {
		if !slices.Contains(h.o.Upstreams, rule.Upstream) {
			writeError(w, http.StatusBadRequest, "invalid_rules",
				fmt.Sprintf("upstream %q is not allowed; use one of %v", rule.Upstream, h.o.Upstreams))
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	saved, err := h.o.Saver.Save(ctx, next)
	switch {
	case errors.Is(err, config.ErrVersionConflict):
		writeError(w, http.StatusConflict, "version_conflict", err.Error())
	case err != nil:
		log.Printf("admin: %v", err)
		writeError(w, http.StatusServiceUnavailable, "store_unavailable", "could not save rules to redis")
	default:
		writeJSON(w, http.StatusOK, saved)
	}
}

func health(degraded bool) string {
	if degraded {
		return "DEGRADED - LOCAL FALLBACK"
	}
	return "HEALTHY"
}

func (h *handler) metrics() Metrics {
	s := h.o.Stats()
	return Metrics{
		NodeID:      h.o.NodeID,
		RuleVersion: h.o.Store.Load().Version,
		Health:      health(s.Degraded()),
		Breaker: BreakerView{
			State:          s.State.String(),
			Degraded:       s.Degraded(),
			Trips:          s.Trips,
			RedisErrors:    s.RedisErrors,
			LocalServed:    s.LocalServed,
			FailOpenServed: s.FailOpenServed,
		},
		Snapshot: h.o.Collector.Snapshot(),
	}
}

func (h *handler) getMetrics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.metrics())
}

func (h *handler) prometheus(w http.ResponseWriter, _ *http.Request) {
	m := h.metrics()
	node := fmt.Sprintf("node=%q", m.NodeID)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

	metric := func(name, kind string, value float64) {
		fmt.Fprintf(w, "# TYPE %s %s\n%s{%s} %g\n", name, kind, name, node, value)
	}
	counter := func(name string, v uint64) { metric(name, "counter", float64(v)) }

	counter("gateway_requests_total", m.Total)
	counter("gateway_allowed_total", m.Allowed)
	counter("gateway_rate_limited_total", m.RateLimited)
	counter("gateway_server_errors_total", m.ServerErrors)
	counter("gateway_upstream_errors_total", m.UpstreamErrors)
	counter("gateway_limiter_errors_total", m.LimiterErrors)
	counter("gateway_client_canceled_total", m.ClientCanceled)
	counter("gateway_no_route_total", m.NoRoute)
	counter("gateway_fallback_served_total", m.Breaker.LocalServed)
	counter("gateway_fail_open_served_total", m.Breaker.FailOpenServed)
	counter("gateway_redis_errors_total", m.Breaker.RedisErrors)
	counter("gateway_breaker_trips_total", m.Breaker.Trips)

	degraded := 0.0
	if m.Breaker.Degraded {
		degraded = 1
	}
	metric("gateway_breaker_degraded", "gauge", degraded)
	metric("gateway_rule_version", "gauge", float64(m.RuleVersion))
	metric("gateway_requests_per_second", "gauge", m.RPS)

	const overhead = "gateway_proxy_overhead_seconds"
	fmt.Fprintf(w, "# TYPE %s gauge\n", overhead)
	for _, q := range []struct {
		q  string
		ms float64
	}{{"0.5", m.Overhead.P50}, {"0.95", m.Overhead.P95}, {"0.99", m.Overhead.P99}} {
		fmt.Fprintf(w, "%s{%s,quantile=%q} %g\n", overhead, node, q.q, q.ms/1000)
	}
}

// CORS lets browsers on the listed origins call both the admin API and the
// proxied routes, and read the rate-limit headers. "*" allows any origin. It
// answers preflights itself, so they never consume quota.
func CORS(origins []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		h := w.Header()
		h.Add("Vary", "Origin")
		if origin != "" && (slices.Contains(origins, origin) || slices.Contains(origins, "*")) {
			h.Set("Access-Control-Allow-Origin", origin)
			h.Set("Access-Control-Expose-Headers",
				"X-RateLimit-Limit, X-RateLimit-Remaining, X-RateLimit-Reset, Retry-After, X-Gateway-Node")
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				h.Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
				h.Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-API-Key")
				h.Set("Access-Control-Max-Age", "600")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
