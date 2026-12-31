import { GATEWAY_URL } from "./config";
import type { NodeMetrics, RuleSet } from "./types";

const TIMEOUT_MS = 3000;

async function getJSON<T>(path: string): Promise<T> {
  const res = await fetch(GATEWAY_URL + path, { cache: "no-store", signal: AbortSignal.timeout(TIMEOUT_MS) });
  if (!res.ok) throw new Error(`GET ${path} returned ${res.status}`);
  return (await res.json()) as T;
}

export const fetchMetrics = () => getJSON<NodeMetrics>("/admin/metrics");
export const fetchRules = () => getJSON<RuleSet>("/admin/rules");

export class SaveError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

export async function saveRules(set: RuleSet, token: string): Promise<RuleSet> {
  const res = await fetch(`${GATEWAY_URL}/admin/rules`, {
    method: "PUT",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify(set),
    signal: AbortSignal.timeout(TIMEOUT_MS * 2),
  });
  if (!res.ok) {
    const body = (await res.json().catch(() => ({}))) as { message?: string };
    throw new SaveError(res.status, body.message ?? `The gateway returned ${res.status}`);
  }
  return (await res.json()) as RuleSet;
}

/** The outcome of one request sent by the simulator. Status 0 means no reply. */
export interface Hit {
  status: number;
  limit: number | null;
  remaining: number | null;
  retryAfter: number | null;
  node: string;
}

export async function sendHit(path: string, apiKey: string | null): Promise<Hit> {
  try {
    const res = await fetch(GATEWAY_URL + path, {
      cache: "no-store",
      headers: apiKey ? { "X-API-Key": apiKey } : {},
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    await res.arrayBuffer(); // drain the body so the connection is reused
    const num = (name: string) => {
      const v = res.headers.get(name);
      return v === null ? null : Number(v);
    };
    return {
      status: res.status,
      limit: num("X-RateLimit-Limit"),
      remaining: num("X-RateLimit-Remaining"),
      retryAfter: num("Retry-After"),
      node: res.headers.get("X-Gateway-Node") ?? "unknown",
    };
  } catch {
    return { status: 0, limit: null, remaining: null, retryAfter: null, node: "unreachable" };
  }
}

/**
 * Parallel requests finish out of order. Ordering a batch by tokens left, with
 * rejections last, restores the order in which the limiter counted them.
 */
export function byConsumption(hits: Hit[]): Hit[] {
  const rank = (h: Hit) => (h.status === 429 ? -1 : (h.remaining ?? -2));
  return [...hits].sort((a, b) => rank(b) - rank(a));
}
