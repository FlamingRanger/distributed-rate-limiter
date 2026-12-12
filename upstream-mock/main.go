// Package main implements a tiny, fast mock upstream microservice used to
// benchmark the gateway. It exposes /v1/search, /v1/data and /healthz.
package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

type response struct {
	Service      string `json:"service"`
	Path         string `json:"path"`
	Method       string `json:"method"`
	ForwardedFor string `json:"forwarded_for"`
	Time         string `json:"time"`
}

// newMux builds the HTTP handler. latency adds an artificial per-request delay
// (0 by default) so we can model slower backends later.
func newMux(service string, latency time.Duration) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	api := func(w http.ResponseWriter, r *http.Request) {
		if latency > 0 {
			time.Sleep(latency)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response{
			Service:      service,
			Path:         r.URL.Path,
			Method:       r.Method,
			ForwardedFor: r.Header.Get("X-Forwarded-For"),
			Time:         time.Now().UTC().Format(time.RFC3339Nano),
		})
	}
	for _, p := range []string{"/v1/search", "/v1/search/", "/v1/data", "/v1/data/"} {
		mux.HandleFunc(p, api)
	}
	return mux
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	port := env("PORT", "8080")
	service := env("SERVICE_NAME", "upstream")
	latencyMs, _ := strconv.Atoi(env("LATENCY_MS", "0"))

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           newMux(service, time.Duration(latencyMs)*time.Millisecond),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Printf("upstream %q listening on :%s (latency=%dms)", service, port, latencyMs)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown: %v", err)
	}
	log.Println("upstream stopped")
}
