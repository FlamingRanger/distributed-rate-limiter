# Distributed Rate Limiter & API Gateway Proxy

High-throughput Go API gateway with distributed (Redis + Lua) rate limiting,
circuit-breaker fallback, hot-reloaded rules, and a live Next.js dashboard.

## Quick start

```bash
make up      # nginx -> 2x gateway -> 2x upstream + redis
make smoke   # shows requests alternating between gateway-1 and gateway-2
make test    # go vet + go test -race
make down
```

| Port | Service |
| :--- | :--- |
| 8000 | Nginx edge load balancer (client entry point) |
| 8080 | core-api upstream (direct, for baselines) |
| 8081 | search-service upstream (direct, for baselines) |
| 6379 | Redis |
| 3000 | Dashboard |

> Status: rate limiting, circuit breaker, dynamic rules, admin API and dashboard
> are in place. Benchmarks and CI land in a later PR.

## Gateway API (Phase 4)

| Endpoint | Purpose |
|---|---|
| `GET /admin/rules` | Current rule set |
| `PUT /admin/rules` | Replace rules (bearer `ADMIN_TOKEN`), applied to all nodes live |
| `GET /admin/metrics` | Counters, proxy overhead percentiles and breaker state for one node |
| `GET /metrics` | The same in Prometheus format |

Try it: `make up`, then `make burst`, `make rules-put`, `make burst`.

## Dashboard

`make up`, then open <http://localhost:3000>. Use `localhost`, not `127.0.0.1`,
or CORS blocks the page.

It shows live metrics per gateway node, edits rules (the local admin token is
`dev-admin-token`) and sends burst or steady traffic through the gateway.

The browser calls the gateway directly, so the gateway address is fixed when the
dashboard is built: set `PUBLIC_GATEWAY_URL` for Compose, or
`NEXT_PUBLIC_GATEWAY_URL` for a build outside Docker.

Dashboard tests (needs Node 20.9+): `(cd dashboard && npm ci && npm test && npm run typecheck && npm run build)`.
