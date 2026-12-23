// Command gateway is the rate-limiting reverse proxy.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/admin"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/config"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/limiter"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/proxy"
	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/telemetry"
)

const redisBudget = 5 * time.Millisecond

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// throttledLogger passes on one go-redis message every few seconds; during an
// outage the client would otherwise log every failed dial.
type throttledLogger struct{ next atomic.Int64 }

func (l *throttledLogger) Printf(_ context.Context, format string, v ...interface{}) {
	now := time.Now().UnixNano()
	due := l.next.Load()
	if now >= due && l.next.CompareAndSwap(due, now+int64(5*time.Second)) {
		log.Printf("redis: "+format, v...)
	}
}

var errNotReady = errors.New("redis limiter not ready")

// lazyLimiter lets the gateway start while Redis is down. Until the Lua scripts
// are loaded it returns errors, which the breaker answers from the fallback.
type lazyLimiter struct {
	inner atomic.Pointer[limiter.RedisLimiter]
}

func (l *lazyLimiter) Allow(ctx context.Context, key string, p limiter.Policy) (limiter.Decision, error) {
	if inner := l.inner.Load(); inner != nil {
		return inner.Allow(ctx, key, p)
	}
	return limiter.Decision{}, errNotReady
}

func (l *lazyLimiter) connect(ctx context.Context, client redis.Scripter) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	inner, err := limiter.NewRedisLimiter(ctx, client, redisBudget)
	if err != nil {
		return err
	}
	l.inner.Store(inner)
	return nil
}

func (l *lazyLimiter) retry(ctx context.Context, client redis.Scripter) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for l.inner.Load() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := l.connect(ctx, client); err == nil {
				log.Println("redis limiter ready")
			}
		}
	}
}

// newRouter keeps health and admin routes outside rate limiting and tags every
// response with the serving node. It avoids ServeMux for the proxy path, which
// would redirect unclean paths before they could be rejected.
func newRouter(node string, origins []string, adminAPI, gateway http.Handler) http.Handler {
	root := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Gateway-Node", node)
		switch p := r.URL.Path; {
		case p == "/healthz":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case p == "/metrics" || p == "/admin" || strings.HasPrefix(p, "/admin/"):
			adminAPI.ServeHTTP(w, r)
		default:
			gateway.ServeHTTP(w, r)
		}
	})
	return admin.CORS(origins, root)
}

func splitList(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	host, _ := os.Hostname()
	port := env("PORT", "9000")
	node := env("NODE_ID", host)
	redisAddr := env("REDIS_ADDR", "localhost:6379")
	search := env("UPSTREAM_SEARCH", "http://localhost:8081")
	core := env("UPSTREAM_CORE", "http://localhost:8080")
	token := os.Getenv("ADMIN_TOKEN")

	hops, err := strconv.Atoi(env("TRUSTED_PROXY_HOPS", "1"))
	if err != nil || hops < 0 {
		return errors.New("TRUSTED_PROXY_HOPS must be a number >= 0")
	}
	identifier, err := proxy.NewIdentifier(os.Getenv("API_KEYS"), hops)
	if err != nil {
		return err
	}
	store, err := config.NewStore(config.DefaultRuleSet(search, core))
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	redis.SetLogger(&throttledLogger{})

	// Hot path: fail fast. MaxRetries and DialerRetries keep retries from
	// stretching the budget.
	hot := redis.NewClient(&redis.Options{
		Addr:                  redisAddr,
		PoolSize:              100,
		MinIdleConns:          25,
		DialTimeout:           100 * time.Millisecond,
		ReadTimeout:           redisBudget,
		WriteTimeout:          redisBudget,
		PoolTimeout:           redisBudget,
		MaxRetries:            -1,
		DialerRetries:         1,
		ContextTimeoutEnabled: true,
	})
	defer func() { _ = hot.Close() }()
	// Rules and Pub/Sub: ordinary timeouts.
	control := redis.NewClient(&redis.Options{Addr: redisAddr, ContextTimeoutEnabled: true})
	defer func() { _ = control.Close() }()

	var background sync.WaitGroup
	defer background.Wait()
	// Runs before Wait, so early returns cannot hang.
	defer stop()

	redisLimiter := &lazyLimiter{}
	if err := redisLimiter.connect(ctx, hot); err != nil {
		log.Printf("redis limiter unavailable, starting degraded: %v", err)
		background.Go(func() { redisLimiter.retry(ctx, hot) })
	}
	fallback := limiter.NewLocalFallback(limiter.LocalFallbackConfig{Replicas: limiter.ReplicasFromEnv()})
	breaker, err := limiter.NewBreaker(redisLimiter, fallback, limiter.BreakerConfig{})
	if err != nil {
		return err
	}

	syncer := config.NewSyncer(control, store, config.SyncerOptions{})
	loadCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	if err := syncer.Reload(loadCtx); err != nil {
		log.Printf("starting with default rules: %v", err)
	}
	cancel()
	background.Go(func() { syncer.Run(ctx) })

	collector := telemetry.New(nil)
	adminAPI := admin.New(admin.Options{
		NodeID: node, Store: store, Saver: syncer, Collector: collector,
		Stats: breaker.Stats, Token: token, Upstreams: []string{search, core},
	})
	gateway := proxy.NewHandler(proxy.Options{
		Store: store, Limiter: breaker, Identifier: identifier,
		Collector: collector, Transport: proxy.NewTransport(),
	})
	if token == "" {
		log.Println("WARNING: ADMIN_TOKEN is empty; anyone can change rules")
	}

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           newRouter(node, splitList(os.Getenv("CORS_ALLOWED_ORIGIN")), adminAPI, gateway),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	failed := make(chan error, 1)
	go func() {
		log.Printf("gateway %q listening on :%s (redis=%s)", node, port, redisAddr)
		failed <- srv.ListenAndServe()
	}()

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, done := context.WithTimeout(context.Background(), 15*time.Second)
	defer done()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("shutdown: %v", err)
	}
	log.Println("gateway stopped")
	return nil
}
