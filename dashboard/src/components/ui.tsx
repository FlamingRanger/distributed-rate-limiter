import type { ReactNode } from "react";

export function Card({ title, note, children }: { title: string; note?: ReactNode; children: ReactNode }) {
  return (
    <section className="min-w-0 rounded-xl border border-line bg-surface p-4 sm:p-5">
      <h2 className="text-base font-semibold">{title}</h2>
      {note ? <p className="mt-1 text-sm text-muted">{note}</p> : null}
      <div className="mt-4">{children}</div>
    </section>
  );
}

export const buttonClass =
  "rounded-lg border border-line bg-surface px-3 py-2 text-sm font-medium hover:bg-page disabled:cursor-not-allowed disabled:opacity-50";
export const primaryButtonClass =
  "rounded-lg bg-accent px-3 py-2 text-sm font-medium text-white hover:opacity-90 disabled:cursor-not-allowed disabled:opacity-50";
export const inputClass = "w-full rounded-lg border border-line bg-surface px-3 py-2 text-sm";

export const tooltipStyle = {
  contentStyle: {
    background: "var(--surface)",
    border: "1px solid var(--line)",
    borderRadius: 8,
    fontSize: 12,
  },
  labelStyle: { color: "var(--muted)" },
  itemStyle: { color: "var(--ink)" },
};

export const axisProps = {
  tick: { fill: "var(--muted)", fontSize: 11 },
  stroke: "var(--axis)",
  tickLine: false,
};
