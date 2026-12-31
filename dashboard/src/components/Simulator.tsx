"use client";

import { useEffect, useRef, useState } from "react";
import { CartesianGrid, ComposedChart, Line, ResponsiveContainer, Scatter, Tooltip, XAxis, YAxis } from "recharts";
import { byConsumption, sendHit, type Hit } from "@/lib/api";
import { DEMO_API_KEY } from "@/lib/config";
import { describeRule, findRule } from "@/lib/rules";
import type { RuleSet } from "@/lib/types";
import { axisProps, buttonClass, Card, inputClass, primaryButtonClass, tooltipStyle } from "./ui";

const BURST_SIZE = 20;
const STEADY_EVERY_MS = 500;
const STEADY_MAX = 120; // stop by itself after about a minute
const KEPT = 100;

type Row = Hit & { n: number };

export function Simulator({ rules, degraded }: { rules: RuleSet | null; degraded: boolean }) {
  const [path, setPath] = useState("/v1/search");
  const [pro, setPro] = useState(false);
  const [rows, setRows] = useState<Row[]>([]);
  const [bursting, setBursting] = useState(false);
  const [steady, setSteady] = useState(false);
  const count = useRef(0);

  const rule = rules ? findRule(rules, path, pro ? "pro" : "anonymous") : undefined;
  const apiKey = pro ? DEMO_API_KEY : null;

  const add = (hits: Hit[]) => {
    const numbered = hits.map((h) => ({ ...h, n: ++count.current }));
    setRows((old) => [...old, ...numbered].slice(-KEPT));
  };
  const addRef = useRef(add);
  addRef.current = add;

  useEffect(() => {
    if (!steady) return;
    let sent = 0;
    let stopped = false;
    const timer = setInterval(async () => {
      const final = ++sent >= STEADY_MAX;
      if (final) clearInterval(timer);
      const hit = await sendHit(path, apiKey);
      if (stopped) return;
      addRef.current([hit]);
      if (final) setSteady(false);
    }, STEADY_EVERY_MS);
    return () => {
      stopped = true;
      clearInterval(timer);
    };
  }, [steady, path, apiKey]);

  async function burst() {
    setBursting(true);
    const hits = await Promise.all(Array.from({ length: BURST_SIZE }, () => sendHit(path, apiKey)));
    add(byConsumption(hits));
    setBursting(false);
  }

  const last = rows[rows.length - 1];
  const fill = last?.limit && last.remaining !== null ? (last.remaining / last.limit) * 100 : 0;
  const ok = rows.filter((r) => r.status === 200).length;
  const limited = rows.filter((r) => r.status === 429).length;
  const data = rows.map((r) => ({ n: r.n, remaining: r.remaining, rejected: r.status === 429 ? 0 : null }));

  return (
    <Card
      title="Try it live"
      note="These requests go from your browser through the load balancer to the rate-limited API. Watch the remaining quota drain, then 429s appear."
    >
      <div className="flex flex-wrap items-end gap-3">
        <label className="text-sm">
          <span className="mb-1 block text-muted">Route</span>
          <select className={inputClass} value={path} onChange={(e) => setPath(e.target.value)}>
            <option>/v1/search</option>
            <option>/v1/data</option>
          </select>
        </label>
        <label className="text-sm">
          <span className="mb-1 block text-muted">Send as</span>
          <select className={inputClass} value={pro ? "pro" : "anonymous"} onChange={(e) => setPro(e.target.value === "pro")}>
            <option value="anonymous">anonymous (limited by IP)</option>
            <option value="pro">pro (demo API key)</option>
          </select>
        </label>
        <button type="button" className={primaryButtonClass} onClick={burst} disabled={bursting}>
          Send {BURST_SIZE} Burst Requests
        </button>
        <button type="button" className={buttonClass} onClick={() => setSteady((s) => !s)}>
          {steady ? "Stop Steady Traffic" : "Simulate Steady Traffic"}
        </button>
        <button type="button" className={buttonClass} onClick={() => setRows([])} disabled={rows.length === 0}>
          Clear
        </button>
      </div>
      <p className="mt-3 text-sm text-muted">
        Active rule: {rule ? `${rule.id} (${describeRule(rule)})` : "not loaded"}. Steady traffic sends 2 requests per second
        for up to a minute.
      </p>

      {degraded ? (
        <p className="mt-3 rounded-lg border-2 p-3 text-sm" style={{ borderColor: "var(--warning)" }}>
          A node is answering without Redis, either because Redis is down or because a reply took longer than 5 ms. Rules
          set to fallback_local give each node its own share of the limit, and fail_open rules let everything through. The
          node tries Redis again after 10 seconds, on its next request.
        </p>
      ) : null}

      <div className="mt-4">
        <div className="flex justify-between text-sm">
          <span>Quota remaining after the last request</span>
          <span className="font-semibold tabular-nums">
            {last?.remaining ?? "–"} / {last?.limit ?? "–"}
          </span>
        </div>
        <div
          className="mt-1 h-3 overflow-hidden rounded-full bg-page"
          role="meter"
          aria-label="Quota remaining"
          aria-valuenow={Math.round(fill)}
          aria-valuemin={0}
          aria-valuemax={100}
        >
          <div className="h-full rounded-full bg-accent transition-[width] duration-300" style={{ width: `${fill}%` }} />
        </div>
        <p className="mt-2 text-sm tabular-nums" aria-live="polite">
          Last {rows.length} requests: <strong>{ok}</strong> allowed, <strong>{limited}</strong> rejected with 429
          {rows.length - ok - limited > 0 ? `, ${rows.length - ok - limited} other` : ""}
          {last?.status === 429 && last.retryAfter ? `. Retry after ${last.retryAfter} s.` : "."}
        </p>
      </div>

      {rows.length > 0 ? (
        <>
          <figure className="mt-4 min-w-0">
            <figcaption className="mb-2 text-sm font-medium">
              Tokens left per request <span className="font-normal text-muted">(orange dot = 429)</span>
            </figcaption>
            <div className="h-48">
              <ResponsiveContainer width="100%" height="100%">
                <ComposedChart data={data} margin={{ top: 8, right: 8, bottom: 0, left: -16 }}>
                  <CartesianGrid stroke="var(--grid)" vertical={false} />
                  <XAxis dataKey="n" minTickGap={24} {...axisProps} />
                  <YAxis width={56} allowDecimals={false} {...axisProps} />
                  <Tooltip {...tooltipStyle} labelFormatter={(n) => `request ${n}`} />
                  <Line dataKey="remaining" name="tokens left" stroke="var(--series-1)" strokeWidth={2} dot={false} isAnimationActive={false} />
                  <Scatter dataKey="rejected" name="429" fill="var(--series-2)" isAnimationActive={false} />
                </ComposedChart>
              </ResponsiveContainer>
            </div>
          </figure>

          <div className="mt-4 max-h-64 overflow-auto">
            <table className="w-full min-w-[420px] text-left text-sm tabular-nums">
              <thead className="sticky top-0 bg-surface text-muted">
                <tr>
                  {["#", "Status", "Remaining", "Limit", "Retry after", "Node"].map((h) => (
                    <th key={h} className="border-b border-line py-1 pr-4 font-medium">
                      {h}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {[...rows].reverse().map((r) => (
                  <tr key={r.n}>
                    <td className="border-b border-line py-1 pr-4">{r.n}</td>
                    <td className="border-b border-line py-1 pr-4 font-medium">
                      {r.status === 200 ? "200 OK" : r.status === 429 ? "429 Too Many" : r.status === 0 ? "no reply" : r.status}
                    </td>
                    <td className="border-b border-line py-1 pr-4">{r.remaining ?? "–"}</td>
                    <td className="border-b border-line py-1 pr-4">{r.limit ?? "–"}</td>
                    <td className="border-b border-line py-1 pr-4">{r.retryAfter === null ? "–" : `${r.retryAfter} s`}</td>
                    <td className="border-b border-line py-1 pr-4">{r.node}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      ) : null}
    </Card>
  );
}
