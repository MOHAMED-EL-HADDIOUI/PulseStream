// Overview page: KPI cards (events/sec, processing lag, data quality,
// failed rate, kafka lag, active pipelines), a live events/sec sparkline fed
// by the WebSocket stream, and a recent-anomalies strip.

import { useCallback, useEffect, useRef, useState } from "react";
import { Link } from "react-router-dom";

import AnomalyFeed from "../components/AnomalyFeed";
import ErrorBanner from "../components/ErrorBanner";
import KpiCard from "../components/KpiCard";
import Sparkline from "../components/Sparkline";
import { fetchOverview } from "../api";
import { useStream } from "../context/StreamContext";
import { usePoll } from "../lib/usePoll";
import { fmtNum, fmtPct, messageOf } from "../lib/format";
import type { Overview } from "../types";

const POLL_MS = 5000;
const SPARK_POINTS = 60;

export default function OverviewPage() {
  const { liveOverview, alerts } = useStream();

  const [rest, setRest] = useState<Overview | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [series, setSeries] = useState<number[]>([]);
  const lastPushedRef = useRef<number>(0);

  // REST poll for the overview snapshot.
  const load = useCallback(async () => {
    try {
      const data = await fetchOverview();
      setRest(data);
      setError(null);
    } catch (err) {
      setError(messageOf(err));
    }
  }, []);

  usePoll(load, POLL_MS);

  // Feed the sparkline from the WS overview push (fall back to REST values).
  useEffect(() => {
    const eps = liveOverview?.events_per_sec ?? rest?.events_per_sec;
    if (eps === undefined || eps === null || !Number.isFinite(eps)) return;
    if (lastPushedRef.current === eps && series.length > 0) return;
    lastPushedRef.current = eps;
    setSeries((prev) => [...prev, eps].slice(-SPARK_POINTS));
  }, [liveOverview, rest, series.length]);

  const data = liveOverview ?? rest;

  const eventsPerSec = data?.events_per_sec;
  const processingLag = data?.processing_lag_sec;
  const qualityScore = data?.quality_score;
  const failedRate = data?.failed_rate;
  const kafkaLag = data?.kafka_lag;
  const activePipelines = data?.active_pipelines;
  const activeDevices = data?.active_devices;
  const openAnomalies = data?.open_anomalies;

  return (
    <div className="space-y-6">
      {error && !data && (
        <ErrorBanner
          message={`API unreachable (${error}). Retrying every ${POLL_MS / 1000}s.`}
          onRetry={() => void load()}
        />
      )}

      {/* KPI row */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-3 2xl:grid-cols-6">
        <KpiCard
          label="Events / sec"
          value={fmtNum(eventsPerSec)}
          accent="emerald"
          sub="ingestion throughput"
        >
          <Sparkline data={series} color="#34d399" height={44} />
        </KpiCard>

        <KpiCard
          label="Processing lag"
          value={
            processingLag !== undefined && processingLag !== null
              ? `${fmtNum(processingLag, 1)}s`
              : "--"
          }
          accent="sky"
          invert
          sub="end-to-end latency"
        />

        <KpiCard
          label="Data quality"
          value={fmtPct(qualityScore)}
          accent="violet"
          sub="composite score, all datasets"
        />

        <KpiCard
          label="Failed rate"
          value={fmtPct(failedRate, 2)}
          accent="rose"
          invert
          sub="rejected / total events"
        />

        <KpiCard
          label="Kafka lag"
          value={fmtNum(kafkaLag)}
          accent="amber"
          invert
          sub="consumer group backlog"
        />

        <KpiCard
          label="Active pipelines"
          value={fmtNum(activePipelines)}
          accent="emerald"
          sub={
            activeDevices !== undefined && activeDevices !== null
              ? `${fmtNum(activeDevices)} active devices`
              : undefined
          }
        />
      </div>

      {/* Open anomalies summary + recent anomalies strip */}
      <div className="grid grid-cols-1 gap-6 xl:grid-cols-3">
        <section className="rounded-lg border border-slate-800 bg-slate-900 xl:col-span-3">
          <header className="flex items-center justify-between border-b border-slate-800 px-4 py-3">
            <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
              Recent anomalies
              {openAnomalies !== undefined && openAnomalies !== null && (
                <span className="ml-2 rounded bg-rose-500/15 px-1.5 py-0.5 font-mono text-[10px] text-rose-400 ring-1 ring-inset ring-rose-500/30">
                  {fmtNum(openAnomalies)} open
                </span>
              )}
            </h2>
            <Link
              to="/anomalies"
              className="text-xs font-medium text-sky-400 hover:text-sky-300"
            >
              View all →
            </Link>
          </header>
          <div className="p-4">
            <AnomalyFeed anomalies={alerts} limit={6} />
          </div>
        </section>
      </div>
    </div>
  );
}
