// Package main is the gateway entrypoint.
//
// PHASE 1 STUB: a plain reverse proxy with a tuned transport and no rate
// limiting. It exists so the Nginx -> gateway -> upstream topology can be
// verified end to end. Later phases move the logic into internal/ packages.
package main

import (
	"context"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func mustParse(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil {
		log.Fatalf("invalid URL %q: %v", raw, err)
	}
	return u
}

func newProxy(target *url.URL, rt http.RoundTripper) *httputil.ReverseProxy {
	p := httputil.NewSingleHostReverseProxy(target)
	p.Transport = rt
	p.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
		log.Printf("upstream error: %v", err)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"bad_gateway"}`))
	}
	return p
}

// newHandler routes /v1/search* to the search upstream and everything else to
// the core upstream, tagging every response with the serving node's ID.
func newHandler(search, core *url.URL, node string) http.Handler {
	transport := &http.Transport{
		MaxIdleConns:        1000,
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
	searchProxy := newProxy(search, transport)
	coreProxy := newProxy(core, transport)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Gateway-Node", node)
		if strings.HasPrefix(r.URL.Path, "/v1/search") {
			searchProxy.ServeHTTP(w, r)
			return
		}
		coreProxy.ServeHTTP(w, r)
	})
	return mux
}

func main() {
	host, _ := os.Hostname()
	port := env("PORT", "9000")
	node := env("NODE_ID", host)
	search := mustParse(env("UPSTREAM_SEARCH", "http://localhost:8081"))
	core := mustParse(env("UPSTREAM_CORE", "http://localhost:8080"))

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           newHandler(search, core, node),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Printf("gateway %q listening on :%s (search=%s core=%s)", node, port, search, core)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown: %v", err)
	}
	log.Println("gateway stopped")
}
