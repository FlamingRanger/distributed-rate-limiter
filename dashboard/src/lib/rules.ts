import type { Algorithm, FailurePolicy, Rule, RuleSet } from "./types";

const MAX_LIMIT = 1_000_000_000;
const MAX_HORIZON_SEC = 30 * 24 * 60 * 60;

/** A rule as typed into the editor. Numbers stay text until they are saved. */
export interface RuleDraft {
  algorithm: Algorithm;
  failurePolicy: FailurePolicy;
  capacity: string;
  refill: string;
  limit: string;
  windowSec: string;
}

export function toDraft(r: Rule): RuleDraft {
  return {
    algorithm: r.algorithm,
    failurePolicy: r.failure_policy ?? "fallback_local",
    capacity: r.capacity?.toString() ?? "",
    refill: r.refill_rate_per_sec?.toString() ?? "",
    limit: r.limit?.toString() ?? "",
    windowSec: r.window_sec?.toString() ?? "",
  };
}

/** Switching algorithm fills empty fields with a roughly equivalent policy. */
export function switchAlgorithm(d: RuleDraft, algorithm: Algorithm): RuleDraft {
  if (algorithm === d.algorithm) return d;
  const next = { ...d, algorithm };
  if (algorithm === "sliding_window") {
    next.limit ||= d.capacity || "60";
    next.windowSec ||= "60";
  } else {
    next.capacity ||= d.limit || "10";
    const perSec = Number(d.limit) / Number(d.windowSec);
    next.refill ||= Number.isFinite(perSec) && perSec > 0 ? String(Number(perSec.toFixed(4))) : "1";
  }
  return next;
}

function wholeNumber(text: string, name: string, max: number): number {
  const n = Number(text);
  if (text.trim() === "" || !Number.isInteger(n) || n < 1 || n > max) {
    throw new Error(`${name} must be a whole number from 1 to ${max}`);
  }
  return n;
}

/**
 * Builds the rule to send. The gateway rejects a rule that carries the other
 * algorithm's fields, so the object is rebuilt rather than patched.
 */
export function toRule(original: Rule, d: RuleDraft): Rule {
  const base = {
    id: original.id,
    match: original.match,
    algorithm: d.algorithm,
    failure_policy: d.failurePolicy,
    upstream: original.upstream,
  };
  if (d.algorithm === "sliding_window") {
    return {
      ...base,
      limit: wholeNumber(d.limit, "Limit", MAX_LIMIT),
      window_sec: wholeNumber(d.windowSec, "Window", MAX_HORIZON_SEC),
    };
  }
  const capacity = wholeNumber(d.capacity, "Capacity", MAX_LIMIT);
  const refill = Number(d.refill);
  if (!Number.isFinite(refill) || refill <= 0) {
    throw new Error("Refill rate must be a number above 0");
  }
  if (capacity / refill > MAX_HORIZON_SEC) {
    throw new Error("Refill rate is too low: a full refill must take at most 30 days");
  }
  return { ...base, capacity, refill_rate_per_sec: refill };
}

function hasPathPrefix(path: string, prefix: string): boolean {
  if (!path.startsWith(prefix)) return false;
  return path.length === prefix.length || prefix.endsWith("/") || path[prefix.length] === "/";
}

/** Mirrors RuleSet.Find in gateway/internal/config/rules.go. */
export function findRule(set: RuleSet, path: string, tier: string): Rule | undefined {
  const find = (t: string) =>
    set.rules
      .filter((r) => (r.match.tier === t || r.match.tier === "*") && hasPathPrefix(path, r.match.route_prefix))
      .sort(
        (a, b) =>
          b.match.route_prefix.length - a.match.route_prefix.length ||
          Number(a.match.tier === "*") - Number(b.match.tier === "*"),
      )[0];
  return find(tier) ?? (tier === "anonymous" ? undefined : find("anonymous"));
}

export function describeRule(r: Rule): string {
  return r.algorithm === "token_bucket"
    ? `token bucket, holds ${r.capacity}, refills ${r.refill_rate_per_sec} per second`
    : `sliding window, ${r.limit} requests per ${r.window_sec} s`;
}
