// Live anomaly feed: newest-first list with severity-colored badges.
// Consumes the WebSocket alert stream (or any Anomaly[]).

import { useEffect, useState } from "react";

import type { Anomaly } from "../types";

import {
  fmtNum,
  severityBadgeClass,
  timeAgo,
  typeLabel,
} from "../lib/format";

interface AnomalyFeedProps {
  anomalies: Anomaly[];
  limit?: number;
  emptyText?: string;
}

export default function AnomalyFeed({
  anomalies,
  limit = 12,
  emptyText = "No live anomalies. The stream is quiet.",
}: AnomalyFeedProps) {
  const items = anomalies.slice(0, limit);
  // Re-render periodically so relative timestamps ("2m ago") stay honest.
  const [, setTick] = useState(0);
  useEffect(() => {
    const timer = setInterval(() => setTick((t) => t + 1), 30_000);
    return () => clearInterval(timer);
  }, []);

  if (items.length === 0) {
    return (
      <div className="flex h-full min-h-[120px] items-center justify-center rounded-md border border-dashed border-slate-800 text-sm text-slate-500">
        {emptyText}
      </div>
    );
  }

  return (
    <ul
      aria-live="polite"
      aria-relevant="additions"
      className="space-y-2"
    >
      {items.map((a) => (
        <li
          key={a.alert_id}
          className="flex items-start justify-between gap-3 rounded-md border border-slate-800 bg-slate-950/60 px-3 py-2.5"
        >
          <div className="min-w-0">
            <div className="flex flex-wrap items-center gap-2">
              <span
                className={`rounded border px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wider ${severityBadgeClass(
                  a.severity,
                )}`}
              >
                {a.severity}
              </span>
              <span className="text-sm font-medium text-slate-200">
                {typeLabel(a.anomaly_type)}
              </span>
              {a.score !== null && a.score !== undefined && (
                <span className="font-mono text-xs text-slate-500">
                  score {fmtNum(a.score, 2)}
                </span>
              )}
            </div>
            <div className="mt-1 truncate font-mono text-xs text-slate-400">
              {a.entity_type}: {a.entity_id}
              {a.region ? ` @ ${a.region}` : ""}
            </div>
          </div>
          <span className="shrink-0 font-mono text-xs text-slate-500">
            {timeAgo(a.detected_at)}
          </span>
        </li>
      ))}
    </ul>
  );
}
