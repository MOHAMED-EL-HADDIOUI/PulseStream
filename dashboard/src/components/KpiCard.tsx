// KPI card: label, monospace value, optional delta arrow and accent color.

import type { ReactNode } from "react";

export type Accent = "emerald" | "amber" | "rose" | "sky" | "violet" | "slate";

// Full class strings so Tailwind JIT keeps them.
const ACCENT_DOT: Record<Accent, string> = {
  emerald: "bg-emerald-400",
  amber: "bg-amber-400",
  rose: "bg-rose-500",
  sky: "bg-sky-400",
  violet: "bg-violet-400",
  slate: "bg-slate-500",
};

const ACCENT_TEXT: Record<Accent, string> = {
  emerald: "text-emerald-400",
  amber: "text-amber-400",
  rose: "text-rose-400",
  sky: "text-sky-400",
  violet: "text-violet-400",
  slate: "text-slate-100",
};

interface KpiCardProps {
  label: string;
  value: string;
  // Signed change vs. previous period. Rendered with an arrow; colored by
  // direction (invert=true means "up is bad", e.g. lag / failures).
  delta?: number | null;
  deltaSuffix?: string;
  invert?: boolean;
  accent?: Accent;
  sub?: string;
  children?: ReactNode; // e.g. an embedded Sparkline
}

export default function KpiCard({
  label,
  value,
  delta,
  deltaSuffix = "%",
  invert = false,
  accent = "slate",
  sub,
  children,
}: KpiCardProps) {
  const hasDelta = delta !== null && delta !== undefined && Number.isFinite(delta);
  const rising = hasDelta && (delta as number) > 0;
  const falling = hasDelta && (delta as number) < 0;
  const good = hasDelta && (invert ? (delta as number) < 0 : (delta as number) > 0);

  return (
    <div className="rounded-lg border border-slate-800 bg-slate-900 p-4">
      <div className="flex items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <span className={`h-1.5 w-1.5 rounded-full ${ACCENT_DOT[accent]}`} />
          <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
            {label}
          </span>
        </div>
        {hasDelta && (rising || falling) && (
          <span
            className={`flex items-center gap-1 font-mono text-xs ${
              good ? "text-emerald-400" : "text-rose-400"
            }`}
          >
            <svg viewBox="0 0 8 8" className={`h-2 w-2 ${falling ? "rotate-180" : ""}`} fill="currentColor">
              <path d="M4 0l4 6H0z" />
            </svg>
            {Math.abs(delta as number).toFixed(1)}
            {deltaSuffix}
          </span>
        )}
      </div>

      <div className={`mt-2 font-mono text-2xl font-semibold tabular-nums ${ACCENT_TEXT[accent]}`}>
        {value}
      </div>

      {sub && <div className="mt-1 text-xs text-slate-500">{sub}</div>}
      {children && <div className="mt-3">{children}</div>}
    </div>
  );
}
