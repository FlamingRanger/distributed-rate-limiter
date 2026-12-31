"use client";

import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { isStale } from "@/lib/metrics";
import type { MetricsState } from "@/lib/useMetrics";
import { axisProps, Card, tooltipStyle } from "./ui";

// A node keeps its color for as long as the page is open (ids sorted).
const NODE_COLORS = ["var(--node-1)", "var(--node-2)", "var(--node-3)"];

interface Series {
  key: string;
  name: string;
  color: string;
}

function Trend({ title, unit, data, series }: { title: string; unit: string; data: object[]; series: Series[] }) {
  return (
    <figure className="min-w-0">
      <figcaption className="mb-2 text-sm font-medium">
        {title} <span className="font-normal text-muted">({unit})</span>
      </figcaption>
      <div className="h-48">
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={data} margin={{ top: 4, right: 8, bottom: 0, left: -16 }}>
            <CartesianGrid stroke="var(--grid)" vertical={false} />
            <XAxis dataKey="time" minTickGap={48} {...axisProps} />
            <YAxis width={56} {...axisProps} />
            <Tooltip {...tooltipStyle} />
            {series.length > 1 ? <Legend wrapperStyle={{ fontSize: 12 }} formatter={(v) => <span style={{ color: "var(--ink)" }}>{v}</span>} /> : null}
            {series.map((s) => (
              <Line
                key={s.key}
                dataKey={s.key}
                name={s.name}
                stroke={s.color}
                strokeWidth={2}
                dot={false}
                isAnimationActive={false}
              />
            ))}
          </LineChart>
        </ResponsiveContainer>
      </div>
    </figure>
  );
}

function Stat({ label, value, note }: { label: string; value: string; note: string }) {
  return (
    <div className="rounded-lg border border-line p-3">
      <div className="text-sm text-muted">{label}</div>
      <div className="mt-1 text-3xl font-semibold">{value}</div>
      <div className="mt-1 text-xs text-muted">{note}</div>
    </div>
  );
}

export function MetricsPanel({ metrics }: { metrics: MetricsState | null }) {
  if (!metrics) {
    return (
      <Card title="Live metrics">
        <p className="text-sm text-muted">Connecting to the gateway…</p>
      </Card>
    );
  }
  const { nodes, totals: t, history, now } = metrics;
  const ids = Object.keys(nodes).sort();
  const rows = history.map((s) => ({ ...s, ...s.p99 }));

  return (
    <Card
      title="Live metrics"
      note="Each gateway node counts its own traffic. Totals add up the nodes heard from in the last 5 seconds; latency percentiles are shown per node because they cannot be averaged."
    >
      {t.health === "UNREACHABLE" ? (
        <p className="mb-4 rounded-lg border-2 p-3 text-sm" style={{ borderColor: "var(--critical)" }}>
          No gateway node is answering. Check that the stack is running and that this page&apos;s address is in
          CORS_ALLOWED_ORIGIN. The numbers below are old.
        </p>
      ) : null}
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
        <Stat label="Requests per second" value={t.rps.toFixed(1)} note={`5 s average across ${t.liveNodes} node(s)`} />
        <Stat label="Blocked with 429" value={`${(t.blockRate * 100).toFixed(1)}%`} note="since the live nodes started" />
        <Stat label="Allowed" value={t.allowed.toLocaleString()} note={`now ${t.allowedRate.toFixed(1)} per second`} />
        <Stat label="Rejected (429)" value={t.rateLimited.toLocaleString()} note={`now ${t.limitedRate.toFixed(1)} per second`} />
      </div>

      <div className="mt-5 grid gap-5 lg:grid-cols-3">
        <Trend title="Traffic" unit="requests per second" data={rows} series={[{ key: "rps", name: "RPS", color: "var(--series-1)" }]} />
        <Trend
          title="Allowed vs 429"
          unit="per second"
          data={rows}
          series={[
            { key: "allowed", name: "allowed", color: "var(--series-1)" },
            { key: "limited", name: "429", color: "var(--series-2)" },
          ]}
        />
        <Trend
          title="p99 proxy overhead"
          unit="ms"
          data={rows}
          series={ids.map((id, i) => ({ key: id, name: id, color: NODE_COLORS[i % NODE_COLORS.length] }))}
        />
      </div>

      <div className="mt-5 overflow-x-auto">
        <table className="w-full min-w-[640px] text-left text-sm tabular-nums">
          <thead className="text-muted">
            <tr>
              {["Node", "Breaker", "RPS", "p50 overhead", "p99 overhead", "Redis errors", "Served by fallback", "Rules"].map((h) => (
                <th key={h} className="border-b border-line py-2 pr-4 font-medium">
                  {h}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {ids.map((id) => {
              const n = nodes[id];
              const m = n.latest;
              const stale = isStale(n, now);
              const ms = (v: number) => (m.overhead_ms.samples ? `${v.toFixed(2)} ms` : "no data");
              return (
                <tr key={id} className={stale ? "text-muted" : undefined}>
                  <td className="border-b border-line py-2 pr-4 font-medium">
                    {id}
                    {stale ? ` (stale ${Math.round((now - n.seenAt) / 1000)} s)` : ""}
                  </td>
                  <td className="border-b border-line py-2 pr-4">{m.breaker.state}</td>
                  <td className="border-b border-line py-2 pr-4">{m.rps.toFixed(1)}</td>
                  <td className="border-b border-line py-2 pr-4">{ms(m.overhead_ms.p50)}</td>
                  <td className="border-b border-line py-2 pr-4">{ms(m.overhead_ms.p99)}</td>
                  <td className="border-b border-line py-2 pr-4">{m.breaker.redis_errors}</td>
                  <td className="border-b border-line py-2 pr-4">{m.breaker.local_served}</td>
                  <td className="border-b border-line py-2 pr-4">v{m.rule_version}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <p className="mt-2 text-xs text-muted">
        A circuit breaker only changes state when traffic arrives, so an idle node can stay open after Redis has recovered.
      </p>
    </Card>
  );
}
