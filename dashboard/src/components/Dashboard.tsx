"use client";

import { useCallback, useEffect, useState } from "react";
import { fetchRules } from "@/lib/api";
import { GATEWAY_URL } from "@/lib/config";
import type { RuleSet } from "@/lib/types";
import { useMetrics } from "@/lib/useMetrics";
import { HealthBadge } from "./HealthBadge";
import { MetricsPanel } from "./MetricsPanel";
import { RuleEditor } from "./RuleEditor";
import { Simulator } from "./Simulator";

export function Dashboard() {
  const metrics = useMetrics();
  const [rules, setRules] = useState<RuleSet | null>(null);
  const [rulesError, setRulesError] = useState<string | null>(null);

  const liveVersion = metrics
    ? Math.max(0, ...Object.values(metrics.nodes).map((n) => n.latest.rule_version))
    : 0;

  const reload = useCallback(async () => {
    try {
      setRules(await fetchRules());
      setRulesError(null);
    } catch (e) {
      setRulesError((e as Error).message);
    }
  }, []);

  // Load once, then again whenever a node reports a different version. The
  // version can also go down, if Redis restarted without its data.
  useEffect(() => {
    reload();
  }, [reload, liveVersion]);

  return (
    <main className="mx-auto max-w-6xl space-y-5 p-4 sm:p-6">
      <header className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold">Distributed Rate Limiter</h1>
          <p className="break-all text-sm text-muted">API gateway at {GATEWAY_URL}</p>
        </div>
        <HealthBadge health={metrics?.totals.health ?? "CONNECTING"} />
      </header>
      <MetricsPanel metrics={metrics} />
      <Simulator rules={rules} degraded={metrics?.totals.health === "DEGRADED - LOCAL FALLBACK"} />
      <RuleEditor rules={rules} liveVersion={liveVersion} error={rulesError} onLoaded={setRules} onReload={reload} />
    </main>
  );
}
