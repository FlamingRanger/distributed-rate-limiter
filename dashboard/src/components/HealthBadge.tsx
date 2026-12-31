import type { Health } from "@/lib/metrics";

const STYLES: Record<Health | "CONNECTING", { color: string; icon: string }> = {
  HEALTHY: { color: "var(--good)", icon: "✓" },
  "DEGRADED - LOCAL FALLBACK": { color: "var(--warning)", icon: "!" },
  UNREACHABLE: { color: "var(--critical)", icon: "✕" },
  CONNECTING: { color: "var(--axis)", icon: "…" },
};

/** The status is written out, so it never depends on color alone. */
export function HealthBadge({ health }: { health: Health | "CONNECTING" }) {
  const { color, icon } = STYLES[health];
  return (
    <span
      role="status"
      className="inline-flex items-center gap-2 rounded-full border-2 px-3 py-1 text-sm font-semibold"
      style={{ borderColor: color }}
    >
      <span
        aria-hidden
        className="grid h-4 w-4 place-items-center rounded-full text-[10px] font-bold text-black"
        style={{ background: color }}
      >
        {icon}
      </span>
      {health}
    </span>
  );
}
