package proxy

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/config"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/telemetry"
)

// Options configures a Handler. All fields are required.
type Options struct {
	Store      *config.Store
	Limiter    limiter.Limiter
	Identifier *Identifier
	Collector  *telemetry.Collector
	Transport  http.RoundTripper
}

// Handler rate limits a request and forwards it to the rule's upstream.
type Handler struct {
	o       Options
	rt      http.RoundTripper
	buffers *bufferPool
	proxies sync.Map // upstream URL string -> *httputil.ReverseProxy
}

// NewHandler builds the pipeline.
func NewHandler(o Options) *Handler {
	return &Handler{o: o, rt: timedTransport{o.Transport}, buffers: newBufferPool()}
}

// timing is carried in the request context so that upstream time can be
// subtracted from the total.
type timing struct {
	start    time.Time
	upstream time.Duration
}

type timingKey struct{}

type timedTransport struct{ next http.RoundTripper }

func (t timedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	began := time.Now()
	res, err := t.next.RoundTrip(r)
	if tm, ok := r.Context().Value(timingKey{}).(*timing); ok {
		tm.upstream = time.Since(began)
	}
	return res, err
}

// recorder notes the status and the overhead at the moment the response
// headers are written, so body streaming is not counted.
type recorder struct {
	http.ResponseWriter
	timing   *timing
	status   int
	overhead time.Duration
}

func (w *recorder) WriteHeader(status int) {
	if w.status == 0 && status >= 200 {
		w.status = status
		w.overhead = time.Since(w.timing.start) - w.timing.upstream
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *recorder) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach Flush and Hijack.
func (w *recorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// ServeHTTP runs identity -> rule -> limit -> headers -> proxy.
//
// If the limiter fails with anything other than a client disconnect (which the
// breaker should make impossible), the rule's failure_policy decides: fail_open
// forwards the request, anything else answers 503. A bug must not silently turn
// limiting off.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// A path such as /v1/data/../search could match one rule here and reach a
	// different route upstream, so only clean paths are accepted.
	if !isClean(r.URL.Path) {
		writeError(w, http.StatusBadRequest, "invalid_path")
		return
	}

	tm := &timing{start: time.Now()}
	rec := &recorder{ResponseWriter: w, timing: tm}

	id := h.o.Identifier.Identify(r)
	rule, ok := h.o.Store.Load().Find(r.URL.Path, id.Tier)
	if !ok {
		// No rule means no upstream and no limit, so refuse.
		writeError(rec, http.StatusNotFound, "no_route")
		h.o.Collector.Record(telemetry.NoRoute, rec.status, rec.overhead)
		return
	}

	policy := rule.Policy()
	d, err := h.o.Limiter.Allow(r.Context(), key(rule, id), policy)
	if err != nil {
		if r.Context().Err() != nil {
			h.o.Collector.Record(telemetry.ClientCanceled, 0, 0)
			return // nobody is listening
		}
		log.Printf("limiter error (rule %s): %v", rule.ID, err)
		if rule.FailurePolicy != limiter.FailOpen {
			setLimitHeaders(rec.Header(), limiter.Decision{Limit: policy.Limit, Reset: time.Second})
			rec.Header().Set("Retry-After", "1")
			writeError(rec, http.StatusServiceUnavailable, "limiter_unavailable")
			h.o.Collector.Record(telemetry.LimiterError, rec.status, rec.overhead)
			return
		}
		d = limiter.Decision{Allowed: true, Limit: policy.Limit, Remaining: policy.Limit}
	}

	setLimitHeaders(rec.Header(), d)
	if !d.Allowed {
		retry := max(ceilSeconds(d.RetryAfter), 1)
		rec.Header().Set("Retry-After", strconv.FormatInt(retry, 10))
		rec.Header().Set("Content-Type", "application/json")
		rec.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(rec, `{"error":"rate_limited","retry_after":`+strconv.FormatInt(retry, 10)+"}")
		h.o.Collector.Record(telemetry.RateLimited, rec.status, rec.overhead)
		return
	}

	// Deferred so the request is counted even if ReverseProxy aborts a half
	// sent response by panicking.
	defer func() { h.o.Collector.Record(telemetry.Allowed, rec.status, rec.overhead) }()
	h.proxyFor(rule.Upstream).ServeHTTP(rec, r.WithContext(context.WithValue(r.Context(), timingKey{}, tm)))
}

// key is rl:{algo}:{tier}:{id}:{route}. Tier and route come from the matched
// rule, so changing a rule's algorithm starts from a clean key.
func key(rule *config.Rule, id Identity) string {
	return strings.Join([]string{"rl", string(rule.Algorithm), rule.Match.Tier, id.ID, rule.Match.RoutePrefix}, ":")
}

func isClean(p string) bool {
	if p == "" || p[0] != '/' {
		return false
	}
	c := path.Clean(p)
	return p == c || p == c+"/"
}

func ceilSeconds(d time.Duration) int64 {
	return int64((max(d, 0) + time.Second - 1) / time.Second)
}

func setLimitHeaders(h http.Header, d limiter.Decision) {
	h.Set("X-RateLimit-Limit", strconv.FormatInt(d.Limit, 10))
	h.Set("X-RateLimit-Remaining", strconv.FormatInt(d.Remaining, 10))
	h.Set("X-RateLimit-Reset", strconv.FormatInt(ceilSeconds(d.Reset), 10))
}

func writeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, `{"error":"`+code+`"}`)
}

// proxyFor returns the cached proxy for an upstream, building it on first use.
func (h *Handler) proxyFor(upstream string) *httputil.ReverseProxy {
	if p, ok := h.proxies.Load(upstream); ok {
		return p.(*httputil.ReverseProxy)
	}
	target, err := url.Parse(upstream)
	if err != nil { // rules are validated, so this cannot happen
		target = &url.URL{}
	}
	p := &httputil.ReverseProxy{
		Transport:  h.rt,
		BufferPool: h.buffers,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			// Rewrite drops X-Forwarded-For; keep the chain and append to it.
			pr.Out.Header["X-Forwarded-For"] = pr.In.Header["X-Forwarded-For"]
			pr.SetXForwarded()
		},
		ModifyResponse: func(res *http.Response) error {
			// The gateway owns these; an upstream must not duplicate them.
			for name := range res.Header {
				if strings.HasPrefix(name, "X-Ratelimit-") || strings.HasPrefix(name, "Access-Control-") {
					res.Header.Del(name)
				}
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				return // client disconnected mid-request
			}
			h.o.Collector.UpstreamError()
			log.Printf("upstream %s: %v", upstream, err)
			writeError(w, http.StatusBadGateway, "bad_gateway")
		},
	}
	actual, _ := h.proxies.LoadOrStore(upstream, p)
	return actual.(*httputil.ReverseProxy)
}
