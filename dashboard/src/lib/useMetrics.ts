"use client";

import { useEffect, useRef, useState } from "react";
import { fetchMetrics } from "./api";
import { ingest, isStale, totals, type Nodes, type Totals } from "./metrics";

const POLL_MS = 1000;
const HISTORY = 120; // about two minutes

export interface Sample {
  time: string;
  rps: number;
  allowed: number;
  limited: number;
  /** p99 overhead in ms per node, keyed by node_id. */
  p99: Record<string, number>;
}

export interface MetricsState {
  nodes: Nodes;
  totals: Totals;
  history: Sample[];
  now: number;
}

/** Polls the gateway and returns null until the first round has finished. */
export function useMetrics(): MetricsState | null {
  const [state, setState] = useState<MetricsState | null>(null);
  const nodes = useRef<Nodes>({});
  const history = useRef<Sample[]>([]);

  useEffect(() => {
    let stopped = false;
    let timer: ReturnType<typeof setTimeout>;

    async function tick() {
      // Two requests in a row usually land on both nodes behind round-robin.
      for (let i = 0; i < 2 && !stopped; i++) {
        try {
          const m = await fetchMetrics();
          nodes.current = ingest(nodes.current, m, Date.now());
        } catch {
          // The node's reading goes stale, which the UI shows.
        }
      }
      if (stopped) return;
      const now = Date.now();
      const t = totals(nodes.current, now);
      const p99: Record<string, number> = {};
      for (const [id, n] of Object.entries(nodes.current)) {
        if (!isStale(n, now) && n.latest.overhead_ms.samples > 0) p99[id] = n.latest.overhead_ms.p99;
      }
      history.current = [
        ...history.current,
        {
          time: new Date(now).toLocaleTimeString([], { hour12: false }),
          rps: round(t.rps),
          allowed: round(t.allowedRate),
          limited: round(t.limitedRate),
          p99,
        },
      ].slice(-HISTORY);
      setState({ nodes: nodes.current, totals: t, history: history.current, now });
      timer = setTimeout(tick, POLL_MS);
    }

    tick();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, []);

  return state;
}

const round = (n: number) => Math.round(n * 100) / 100;
