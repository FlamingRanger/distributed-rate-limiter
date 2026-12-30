package proxy

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/config"
)

// Identity is who a request is rate limited as.
type Identity struct {
	ID   string // "key:<hash>", "token:<hash>" or "ip:<address>"
	Tier string
}

// Identifier derives identities. Only credentials registered in advance count:
// otherwise a client could send a new random X-API-Key on every request and get
// a fresh quota each time.
type Identifier struct {
	tiers       map[string]string // credential hash -> tier
	trustedHops int
}

func hashSecret(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:16])
}

// NewIdentifier parses apiKeys ("secret:tier,secret:tier"). Only hashes are
// kept. trustedHops is the number of proxies in front of the gateway that
// append to X-Forwarded-For; 0 ignores the header.
func NewIdentifier(apiKeys string, trustedHops int) (*Identifier, error) {
	id := &Identifier{tiers: map[string]string{}, trustedHops: trustedHops}
	for i, entry := range strings.Split(apiKeys, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		secret, tier, ok := strings.Cut(entry, ":")
		if !ok || secret == "" || tier == "" || tier == config.TierAny {
			// The entry is not echoed back: it holds a secret.
			return nil, fmt.Errorf("API_KEYS entry %d must look like secret:tier", i+1)
		}
		id.tiers[hashSecret(secret)] = tier
	}
	return id, nil
}

// Identify checks X-API-Key, then a bearer token, then falls back to the
// client IP. Unregistered credentials are ignored.
func (i *Identifier) Identify(r *http.Request) Identity {
	if key := r.Header.Get("X-API-Key"); key != "" {
		h := hashSecret(key)
		if tier, ok := i.tiers[h]; ok {
			return Identity{ID: "key:" + h, Tier: tier}
		}
	}
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if ok && strings.EqualFold(scheme, "Bearer") {
		h := hashSecret(strings.TrimSpace(token))
		if tier, ok := i.tiers[h]; ok {
			return Identity{ID: "token:" + h, Tier: tier}
		}
	}
	return Identity{ID: "ip:" + i.ClientIP(r), Tier: config.TierAnonymous}
}

// ClientIP reads X-Forwarded-For from the right. Each proxy appends the address
// it saw, so entries further left are whatever the client chose to send. With
// more trusted hops than entries, the leftmost entry is used.
func (i *Identifier) ClientIP(r *http.Request) string {
	if i.trustedHops > 0 {
		if values := r.Header.Values("X-Forwarded-For"); len(values) > 0 {
			parts := strings.Split(strings.Join(values, ","), ",")
			entry := strings.TrimSpace(parts[max(len(parts)-i.trustedHops, 0)])
			if addr, err := netip.ParseAddr(entry); err == nil {
				return addr.Unmap().String()
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
