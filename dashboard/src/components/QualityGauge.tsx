// Quality score bar (0..1) with violet accent and pass/total check counts.
// Thresholds: >=0.97 healthy (emerald), >=0.90 warning (amber), else
// critical (rose); the dataset label stays violet per the design system.

import { fmtPct, timeAgo } from "../lib/format";
import type { QualityScore } from "../types";

function barColor(score: number): string {
  if (score >= 0.97) return "bg-emerald-500";
  if (score >= 0.9) return "bg-amber-500";
  return "bg-rose-500";
}

function textColor(score: number): string {
  if (score >= 0.97) return "text-emerald-400";
  if (score >= 0.9) return "text-amber-400";
  return "text-rose-400";
}

interface QualityGaugeProps {
  score: QualityScore;
}

export default function QualityGauge({ score }: QualityGaugeProps) {
  const pct = Math.max(0, Math.min(1, score.score)) * 100;

  return (
    <div className="rounded-lg border border-slate-800 bg-slate-900 p-4">
      <div className="flex items-center justify-between gap-3">
        <span className="truncate font-mono text-xs text-violet-300" title={score.dataset}>
          {score.dataset}
        </span>
        <span className={`font-mono text-lg font-semibold tabular-nums ${textColor(score.score)}`}>
          {fmtPct(score.score)}
        </span>
      </div>

      <div className="mt-3 h-2 w-full overflow-hidden rounded-full bg-slate-800">
        <div
          className={`h-full rounded-full transition-all duration-500 ${barColor(score.score)}`}
          style={{ width: `${pct}%` }}
        />
      </div>

      <div className="mt-2 flex items-center justify-between text-xs text-slate-500">
        <span className="font-mono">
          {score.checks_passed}/{score.checks_total} checks passed
        </span>
        <span>{timeAgo(score.updated_at)}</span>
      </div>
    </div>
  );
}
