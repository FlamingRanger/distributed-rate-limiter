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

> Status: Phase 1 (scaffold). Rate limiting, circuit breaker, dynamic rules,
> dashboard and benchmarks land in subsequent PRs.