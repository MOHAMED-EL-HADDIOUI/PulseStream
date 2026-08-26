// Anomalies page: live feed (WebSocket alert stream, HTTP /v1/anomalies/live
// fallback) plus a history table with type/severity filters driven by
// GET /v1/anomalies?type=&severity=&limit=.

import { useCallback, useEffect, useState } from "react";

import AnomalyFeed from "../components/AnomalyFeed";
import AnomalyTable from "../components/AnomalyTable";
import type { AnomalyFilters } from "../components/AnomalyTable";
import ErrorBanner from "../components/ErrorBanner";
import { fetchAnomalies, fetchLiveAnomalies } from "../api";
import { useStream } from "../context/StreamContext";
import { messageOf } from "../lib/format";
import type { Anomaly } from "../types";

const POLL_MS = 10000;
const HISTORY_LIMIT = 50;

export default function AnomaliesPage() {
  const { alerts: wsAlerts } = useStream();

  // Live feed: prefer the WebSocket stream; fall back to polling /anomalies/live.
  const [httpLive, setHttpLive] = useState<Anomaly[]>([]);
  const [liveError, setLiveError] = useState<string | null>(null);

  const loadLive = useCallback(async () => {
    try {
      const data = await fetchLiveAnomalies(25);
      setHttpLive(data);
      setLiveError(null);
    } catch (err) {
      setLiveError(messageOf(err));
    }
  }, []);

  useEffect(() => {
    void loadLive();
    const timer = setInterval(() => void loadLive(), POLL_MS);
    return () => clearInterval(timer);
  }, [loadLive]);

  // History with filters.
  const [filters, setFilters] = useState<AnomalyFilters>({ type: "", severity: "" });
  const [history, setHistory] = useState<Anomaly[]>([]);
  const [historyError, setHistoryError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const loadHistory = useCallback(async () => {
    setLoading(true);
    try {
      const data = await fetchAnomalies({
        type: filters.type || undefined,
        severity: filters.severity || undefined,
        limit: HISTORY_LIMIT,
      });
      setHistory(data);
      setHistoryError(null);
    } catch (err) {
      setHistoryError(messageOf(err));
    } finally {
      setLoading(false);
    }
  }, [filters]);

  useEffect(() => {
    void loadHistory();
  }, [loadHistory]);

  const liveAnomalies = wsAlerts.length > 0 ? wsAlerts : httpLive;

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-1 gap-6 xl:grid-cols-3">
        {/* Live feed */}
        <section className="rounded-lg border border-slate-800 bg-slate-900">
          <header className="flex items-center justify-between border-b border-slate-800 px-4 py-3">
            <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
              Live feed
            </h2>
            <span className="text-[10px] uppercase tracking-widest text-slate-500">
              {wsAlerts.length > 0 ? "websocket" : "polling"}
            </span>
          </header>
          <div className="max-h-[520px] overflow-y-auto p-4">
            {liveError && wsAlerts.length === 0 && httpLive.length === 0 && (
              <ErrorBanner className="mb-3" message={liveError} onRetry={() => void loadLive()} />
            )}
            <AnomalyFeed anomalies={liveAnomalies} limit={30} />
          </div>
        </section>

        {/* Summary counts */}
        <section className="rounded-lg border border-slate-800 bg-slate-900 p-4 xl:col-span-2">
          <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
            History
          </h2>
          <p className="mt-1 text-sm text-slate-500">
            Anomaly incidents mirrored from Kafka alerts.anomalies into Postgres,
            filterable by type and severity.
          </p>
          {historyError && (
            <ErrorBanner className="mt-3" message={historyError} onRetry={() => void loadHistory()} />
          )}
          <div className="mt-4">
            <AnomalyTable
              anomalies={history}
              filters={filters}
              onFiltersChange={setFilters}
              loading={loading}
            />
          </div>
        </section>
      </div>
    </div>
  );
}
