import { describe, expect, it } from "vitest";
import { byConsumption, type Hit } from "./api";
import { ingest, isStale, totals, type Nodes } from "./metrics";
import { findRule, switchAlgorithm, toDraft, toRule } from "./rules";
import type { NodeMetrics, Rule, RuleSet } from "./types";

const node = (id: string, over: Partial<NodeMetrics> = {}, degraded = false): NodeMetrics => ({
  node_id: id,
  rule_version: 1,
  health: degraded ? "DEGRADED - LOCAL FALLBACK" : "HEALTHY",
  breaker: { state: degraded ? "open" : "closed", degraded, trips: 0, redis_errors: 0, local_served: 0, fail_open_served: 0 },
  uptime_seconds: 10,
  rps: 2,
  total: 0,
  allowed: 0,
  rate_limited: 0,
  server_errors: 0,
  upstream_errors: 0,
  limiter_errors: 0,
  client_canceled: 0,
  no_route: 0,
  overhead_ms: { samples: 0, p50: 0, p95: 0, p99: 0 },
  ...over,
});

describe("metrics", () => {
  it("sums nodes and computes the block rate", () => {
    let nodes: Nodes = ingest({}, node("gateway-1", { allowed: 6, rate_limited: 2 }), 0);
    nodes = ingest(nodes, node("gateway-2", { allowed: 4, rate_limited: 8 }), 0);
    const t = totals(nodes, 100);
    expect(t).toMatchObject({ health: "HEALTHY", liveNodes: 2, rps: 4, allowed: 10, rateLimited: 10, blockRate: 0.5 });
  });

  it("measures rates from counter deltas and survives a restart", () => {
    let nodes = ingest({}, node("a", { uptime_seconds: 10, allowed: 10 }), 0);
    nodes = ingest(nodes, node("a", { uptime_seconds: 12, allowed: 20, rate_limited: 4 }), 2000);
    expect(nodes.a.allowedRate).toBe(5);
    expect(nodes.a.limitedRate).toBe(2);
    nodes = ingest(nodes, node("a", { uptime_seconds: 1, allowed: 1 }), 3000);
    expect(nodes.a.allowedRate).toBe(0);
  });

  it("keeps the older reading when polled again within half a second", () => {
    let nodes = ingest({}, node("a", { uptime_seconds: 10, allowed: 10 }), 0);
    nodes = ingest(nodes, node("a", { uptime_seconds: 10.01, allowed: 11 }), 10);
    expect(nodes.a.latest.allowed).toBe(10);
    expect(nodes.a.seenAt).toBe(10);
  });

  it("reports degraded, stale and unreachable", () => {
    const nodes = ingest(ingest({}, node("a", {}, true), 0), node("b"), 8000);
    expect(totals(nodes, 1000).health).toBe("DEGRADED - LOCAL FALLBACK");
    expect(isStale(nodes.a, 8000)).toBe(true);
    expect(totals(nodes, 8000)).toMatchObject({ health: "HEALTHY", liveNodes: 1 });
    expect(totals(nodes, 60_000).health).toBe("UNREACHABLE");
  });
});

const bucket: Rule = {
  id: "anon",
  match: { route_prefix: "/v1/search", tier: "anonymous" },
  algorithm: "token_bucket",
  capacity: 10,
  refill_rate_per_sec: 1,
  upstream: "http://search-service:8081",
};
const fallbackRule: Rule = {
  id: "default",
  match: { route_prefix: "/", tier: "anonymous" },
  algorithm: "sliding_window",
  limit: 60,
  window_sec: 60,
  upstream: "http://core-api:8080",
};

describe("rules", () => {
  it("drops the old algorithm's fields when switching", () => {
    const rule = toRule(bucket, switchAlgorithm(toDraft(bucket), "sliding_window"));
    expect(rule).toMatchObject({ algorithm: "sliding_window", limit: 10, window_sec: 60 });
    expect(rule).not.toHaveProperty("capacity");
    expect(rule).not.toHaveProperty("refill_rate_per_sec");
    const back = toRule(fallbackRule, switchAlgorithm(toDraft(fallbackRule), "token_bucket"));
    expect(back).toMatchObject({ capacity: 60, refill_rate_per_sec: 1 });
    expect(back).not.toHaveProperty("limit");
  });

  it("rejects bad numbers", () => {
    for (const capacity of ["", "0", "-1", "1.5", "abc"]) {
      expect(() => toRule(bucket, { ...toDraft(bucket), capacity })).toThrow(/Capacity/);
    }
    expect(() => toRule(bucket, { ...toDraft(bucket), refill: "0" })).toThrow(/Refill/);
    expect(() => toRule(bucket, { ...toDraft(bucket), refill: "0.000001" })).toThrow(/30 days/);
  });

  it("matches routes like the gateway does", () => {
    const set: RuleSet = { version: 1, rules: [fallbackRule, bucket] };
    expect(findRule(set, "/v1/search", "anonymous")?.id).toBe("anon");
    expect(findRule(set, "/v1/search", "pro")?.id).toBe("anon");
    expect(findRule(set, "/v1/searching", "anonymous")?.id).toBe("default");
  });
});

describe("byConsumption", () => {
  it("orders allowed hits by tokens left, rejections last", () => {
    const hit = (status: number, remaining: number): Hit => ({ status, remaining, limit: 3, retryAfter: null, node: "a" });
    const sorted = byConsumption([hit(429, 0), hit(200, 0), hit(200, 2), hit(200, 1)]);
    expect(sorted.map((h) => `${h.status}:${h.remaining}`)).toEqual(["200:2", "200:1", "200:0", "429:0"]);
  });
});
