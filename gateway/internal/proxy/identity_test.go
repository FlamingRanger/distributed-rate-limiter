package proxy_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/proxy"
)

func TestIdentify(t *testing.T) {
	ids, err := proxy.NewIdentifier("pro-key:pro, tok:gold", 1)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name                 string
		headers              map[string]string
		wantPrefix, wantTier string
	}{
		{"api key beats bearer", map[string]string{"X-API-Key": "pro-key", "Authorization": "Bearer tok"}, "key:", "pro"},
		{"bearer", map[string]string{"Authorization": "bearer tok"}, "token:", "gold"},
		{"unknown key falls to bearer", map[string]string{"X-API-Key": "nope", "Authorization": "Bearer tok"}, "token:", "gold"},
		{"unknown credentials use IP", map[string]string{"X-API-Key": "nope"}, "ip:192.0.2.1", "anonymous"},
		{"no credentials", nil, "ip:192.0.2.1", "anonymous"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/", nil) // RemoteAddr 192.0.2.1:1234
			for k, v := range tc.headers {
				r.Header.Set(k, v)
			}
			got := ids.Identify(r)
			if !strings.HasPrefix(got.ID, tc.wantPrefix) || got.Tier != tc.wantTier {
				t.Fatalf("got %+v", got)
			}
			if strings.Contains(got.ID, "pro-key") || strings.HasSuffix(got.ID, ":tok") {
				t.Fatalf("raw secret in id %q", got.ID)
			}
		})
	}
}

func TestClientIP(t *testing.T) {
	cases := []struct {
		name string
		hops int
		xff  []string
		want string
	}{
		{"rightmost by default", 1, []string{"6.6.6.6, 203.0.113.7"}, "203.0.113.7"},
		{"two trusted proxies", 2, []string{"6.6.6.6, 203.0.113.7, 10.0.0.1"}, "203.0.113.7"},
		{"more hops than entries", 9, []string{"203.0.113.7, 10.0.0.1"}, "203.0.113.7"},
		{"repeated headers", 1, []string{"6.6.6.6", "203.0.113.7"}, "203.0.113.7"},
		{"ipv6", 1, []string{"2001:db8::1"}, "2001:db8::1"},
		{"garbage falls back", 1, []string{"not-an-ip"}, "192.0.2.1"},
		{"missing falls back", 1, nil, "192.0.2.1"},
		{"zero hops ignores header", 0, []string{"203.0.113.7"}, "192.0.2.1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ids, _ := proxy.NewIdentifier("", tc.hops)
			r := httptest.NewRequest("GET", "/", nil)
			for _, v := range tc.xff {
				r.Header.Add("X-Forwarded-For", v)
			}
			if got := ids.ClientIP(r); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestNewIdentifierRejectsBadEntries(t *testing.T) {
	for _, bad := range []string{"nocolon", ":pro", "key:", "key:*"} {
		if _, err := proxy.NewIdentifier(bad, 1); err == nil {
			t.Errorf("%q: want error", bad)
		}
	}
}
