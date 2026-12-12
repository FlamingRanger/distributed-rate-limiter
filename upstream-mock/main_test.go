package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAPIEndpoints(t *testing.T) {
	srv := httptest.NewServer(newMux("search-service", 0))
	defer srv.Close()

	for _, path := range []string{"/v1/search", "/v1/data"} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+path, nil)
		req.Header.Set("X-Forwarded-For", "203.0.113.7")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status = %d, want 200", path, resp.StatusCode)
		}
		var body response
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("%s: decode: %v", path, err)
		}
		resp.Body.Close()
		if body.Service != "search-service" || body.Path != path || body.ForwardedFor != "203.0.113.7" {
			t.Fatalf("%s: unexpected body %+v", path, body)
		}
	}
}

func TestHealthzAndNotFound(t *testing.T) {
	srv := httptest.NewServer(newMux("x", 0))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz: err=%v status=%v", err, resp)
	}
	resp.Body.Close()

	resp, err = http.Get(srv.URL + "/nope")
	if err != nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown path: err=%v status=%v", err, resp)
	}
	resp.Body.Close()
}
