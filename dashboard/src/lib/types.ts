// Shapes of the gateway's admin API (gateway/internal/admin and internal/config).

export type Algorithm = "token_bucket" | "sliding_window";
export type FailurePolicy = "fallback_local" | "fail_open";

export interface Rule {
  id: string;
  match: { route_prefix: string; tier: string };
  algorithm: Algorithm;
  capacity?: number;
  refill_rate_per_sec?: number;
  limit?: number;
  window_sec?: number;
  failure_policy?: FailurePolicy;
  upstream: string;
}

export interface RuleSet {
  version: number;
  rules: Rule[];
}

/** Body of GET /admin/metrics. It describes one gateway node only. */
export interface NodeMetrics {
  node_id: string;
  rule_version: number;
  health: string;
  breaker: {
    state: "closed" | "open" | "half-open";
    degraded: boolean;
    trips: number;
    redis_errors: number;
    local_served: number;
    fail_open_served: number;
  };
  uptime_seconds: number;
  rps: number;
  total: number;
  allowed: number;
  rate_limited: number;
  server_errors: number;
  upstream_errors: number;
  limiter_errors: number;
  client_canceled: number;
  no_route: number;
  overhead_ms: { samples: number; p50: number; p95: number; p99: number };
}
