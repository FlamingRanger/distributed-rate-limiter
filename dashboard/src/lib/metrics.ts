// Every gateway node keeps its own counters and the load balancer picks which
// node answers a poll, so the dashboard keeps the latest reading per node_id
// and combines them here.

import type { NodeMetrics } from "./types";

/** A node not heard from for this long is shown as stale and left out of totals. */
export const STALE_AFTER_MS = 5000;

export interface NodeState {
  latest: NodeMetrics;
  seenAt: number;
  /** Requests per second between the last two readings of this node. */
  allowedRate: number;
  limitedRate: number;
}

export type Nodes = Record<string, NodeState>;

export function ingest(nodes: Nodes, m: NodeMetrics, now: number): Nodes {
  const prev = nodes[m.node_id];
  let allowedRate = 0;
  let limitedRate = 0;
  if (prev) {
    const seconds = m.uptime_seconds - prev.latest.uptime_seconds;
    // Two polls in one tick can reach the same node a few ms apart. Keep the
    // older reading so that rates are measured over a useful interval.
    if (seconds >= 0 && seconds < 0.5) {
      return { ...nodes, [m.node_id]: { ...prev, seenAt: now } };
    }
    // A negative interval means the node restarted and its counters reset.
    if (seconds > 0) {
      allowedRate = Math.max(0, m.allowed - prev.latest.allowed) / seconds;
      limitedRate = Math.max(0, m.rate_limited - prev.latest.rate_limited) / seconds;
    }
  }
  return { ...nodes, [m.node_id]: { latest: m, seenAt: now, allowedRate, limitedRate } };
}

export function isStale(n: NodeState, now: number): boolean {
  return now - n.seenAt > STALE_AFTER_MS;
}

export type Health = "HEALTHY" | "DEGRADED - LOCAL FALLBACK" | "UNREACHABLE";

export interface Totals {
  health: Health;
  liveNodes: number;
  rps: number;
  allowedRate: number;
  limitedRate: number;
  allowed: number;
  rateLimited: number;
  /** Share of all limiter decisions that were 429, from 0 to 1. */
  blockRate: number;
}

export function totals(nodes: Nodes, now: number): Totals {
  const live = Object.values(nodes).filter((n) => !isStale(n, now));
  const sum = (f: (n: NodeState) => number) => live.reduce((a, n) => a + f(n), 0);
  const allowed = sum((n) => n.latest.allowed);
  const rateLimited = sum((n) => n.latest.rate_limited);
  const degraded = live.some((n) => n.latest.breaker.degraded);
  return {
    health: live.length === 0 ? "UNREACHABLE" : degraded ? "DEGRADED - LOCAL FALLBACK" : "HEALTHY",
    liveNodes: live.length,
    rps: sum((n) => n.latest.rps),
    allowedRate: sum((n) => n.allowedRate),
    limitedRate: sum((n) => n.limitedRate),
    allowed,
    rateLimited,
    blockRate: allowed + rateLimited === 0 ? 0 : rateLimited / (allowed + rateLimited),
  };
}
