package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func fakeUpstream(name string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, name+":"+r.URL.Path)
	}))
}

func TestRoutingAndNodeHeader(t *testing.T) {
	search := fakeUpstream("search")
	defer search.Close()
	core := fakeUpstream("core")
	defer core.Close()

	su, _ := url.Parse(search.URL)
	cu, _ := url.Parse(core.URL)
	gw := httptest.NewServer(newHandler(su, cu, "gateway-test"))
	defer gw.Close()

	cases := map[string]string{
		"/v1/search": "search:/v1/search",
		"/v1/data":   "core:/v1/data",
	}
	for path, want := range cases {
		resp, err := http.Get(gw.URL + path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if strings.TrimSpace(string(body)) != want {
			t.Fatalf("%s: body = %q, want %q", path, body, want)
		}
		if got := resp.Header.Get("X-Gateway-Node"); got != "gateway-test" {
			t.Fatalf("%s: X-Gateway-Node = %q", path, got)
		}
	}
}

func TestBadGatewayWhenUpstreamDown(t *testing.T) {
	dead, _ := url.Parse("http://127.0.0.1:1") // nothing listens here
	gw := httptest.NewServer(newHandler(dead, dead, "n"))
	defer gw.Close()

	resp, err := http.Get(gw.URL + "/v1/data")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", resp.StatusCode)
	}
}
