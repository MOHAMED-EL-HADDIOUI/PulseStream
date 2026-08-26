// Regions page: per-region health cards (temp avg, events, anomaly count)
// built from GET /v1/metrics/realtime grouped by region, merged with the
// live WindowMetric pushes from the WebSocket stream.

import { useCallback, useMemo, useState } from "react";

import ErrorBanner from "../components/ErrorBanner";
import KpiCard from "../components/KpiCard";
import { fetchRealtimeMetrics } from "../api";
import { metricKey, useStream } from "../context/StreamContext";
import { fmtNum, messageOf } from "../lib/format";
import { usePoll } from "../lib/usePoll";
import type { WindowMetric } from "../types";

const POLL_MS = 5000;
const WINDOW = "5s";

// Known regions (dim_devices seed); REST data may add more.
const KNOWN_REGIONS = ["CASA-01", "CASA-02", "RBAT-01", "TNGR-01", "AGDR-01"];

interface RegionAgg {
  region: string;
  tempAvg: number | null;
  events: number;
  errors: number;
  anomalies: number;
  lateEvents: number;
  updatedAt: number | null;
}

function aggregate(metrics: WindowMetric[], anomalyCountByRegion: Map<string, number>): RegionAgg[] {
  const byRegion = new Map<string, RegionAgg>();
  const ensure = (region: string): RegionAgg => {
    let agg = byRegion.get(region);
    if (!agg) {
      agg = {
        region,
        tempAvg: null,
        events: 0,
        errors: 0,
        anomalies: anomalyCountByRegion.get(region) ?? 0,
        lateEvents: 0,
        updatedAt: null,
      };
      byRegion.set(region, agg);
    }
    return agg;
  };

  for (const m of metrics) {
    const agg = ensure(m.region);
    switch (m.metric_name) {
      case "avg_temperature":
        agg.tempAvg = m.metric_value;
        break;
      case "event_count":
        agg.events += m.metric_value;
        break;
      case "error_count":
        agg.errors += m.metric_value;
        break;
      default:
        break;
    }
    agg.lateEvents += m.late_events;
    if (agg.updatedAt === null || m.computed_at > agg.updatedAt) {
      agg.updatedAt = m.computed_at;
    }
  }

  return [...byRegion.values()].sort((a, b) => a.region.localeCompare(b.region));
}

export default function RegionsPage() {
  const { metrics: wsMetrics, alerts } = useStream();

  const [rest, setRest] = useState<WindowMetric[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const load = useCallback(async () => {
    try {
      const data = await fetchRealtimeMetrics({ window: WINDOW });
      setRest(data);
      setError(null);
    } catch (err) {
      setError(messageOf(err));
    } finally {
      setLoading(false);
    }
  }, []);

  usePoll(load, POLL_MS);

  const regions = useMemo(() => {
    // Latest REST window per (region, metric_name); live WS pushes override.
    const latest = new Map<string, WindowMetric>();
    for (const m of rest) {
      latest.set(metricKey(m.region, m.metric_name), m);
    }
    for (const m of Object.values(wsMetrics)) {
      latest.set(metricKey(m.region, m.metric_name), m);
    }

    // Anomaly counts per region from the live WS alert stream.
    const anomalyCount = new Map<string, number>();
    for (const a of alerts) {
      if (!a.region) continue;
      anomalyCount.set(a.region, (anomalyCount.get(a.region) ?? 0) + 1);
    }

    const agg = aggregate([...latest.values()], anomalyCount);
    const seen = new Set(agg.map((r) => r.region));
    const known = KNOWN_REGIONS.filter((r) => !seen.has(r)).map((region) => ({
      region,
      tempAvg: null,
      events: 0,
      errors: 0,
      anomalies: anomalyCount.get(region) ?? 0,
      lateEvents: 0,
      updatedAt: null,
    }));
    return [...agg, ...known].sort((a, b) => a.region.localeCompare(b.region));
  }, [rest, wsMetrics, alerts]);

  return (
    <div className="space-y-6">
      <header className="flex items-center justify-between">
        <div>
          <h2 className="text-base font-semibold text-slate-100">Region health</h2>
          <p className="mt-1 text-sm text-slate-500">
            Window {WINDOW} tumbling aggregates per region (temp avg, events, errors, anomalies).
          </p>
        </div>
        {loading && <span className="animate-pulse text-xs text-slate-500">loading...</span>}
      </header>

      {error && regions.every((r) => r.events === 0) && (
        <ErrorBanner
          message={`Metrics unavailable (${error}). Retrying every ${POLL_MS / 1000}s.`}
          onRetry={() => void load()}
        />
      )}

      <div className="grid grid-cols-1 gap-4 md:grid-cols-2 2xl:grid-cols-3">
        {regions.map((r) => {
          const hot = r.tempAvg !== null && r.tempAvg >= 70;
          const anomalous = r.anomalies > 0;
          return (
            <div key={r.region} className="rounded-lg border border-slate-800 bg-slate-900 p-4">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-2">
                  <span
                    className={`h-2 w-2 rounded-full ${
                      anomalous ? "bg-rose-500" : hot ? "bg-amber-400" : "bg-emerald-400"
                    }`}
                  />
                  <span className="font-mono text-sm font-semibold text-slate-100">{r.region}</span>
                </div>
                <span className="text-[10px] uppercase tracking-widest text-slate-500">
                  {anomalous ? "anomalies" : hot ? "warm" : "healthy"}
                </span>
              </div>

              <div className="mt-4 grid grid-cols-3 gap-3">
                <KpiCard
                  label="Temp avg"
                  value={r.tempAvg !== null ? `${fmtNum(r.tempAvg, 1)} C` : "--"}
                  accent={hot ? "amber" : "sky"}
                />
                <KpiCard label="Events" value={fmtNum(r.events)} accent="emerald" />
                <KpiCard
                  label="Anomalies"
                  value={fmtNum(r.anomalies)}
                  accent={anomalous ? "rose" : "slate"}
                />
              </div>

              <div className="mt-3 flex items-center justify-between border-t border-slate-800 pt-3 text-xs text-slate-500">
                <span className="font-mono">errors {fmtNum(r.errors)}</span>
                <span className="font-mono">late {fmtNum(r.lateEvents)}</span>
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
