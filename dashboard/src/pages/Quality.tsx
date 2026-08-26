// Quality page: per-dataset score gauges (GET /v1/quality/scores) and a
// check run-history table (GET /v1/quality/runs?dataset=&limit=).

import { useCallback, useEffect, useMemo, useState } from "react";

import ErrorBanner from "../components/ErrorBanner";
import QualityGauge from "../components/QualityGauge";
import { fetchQualityRuns, fetchQualityScores } from "../api";
import { fmtDateTime, fmtMeasure, messageOf } from "../lib/format";
import { usePoll } from "../lib/usePoll";
import type { QualityRun, QualityScore } from "../types";
import { selectClass } from "../lib/ui";

const POLL_MS = 15000;
const RUN_LIMIT = 40;

function statusBadge(status: string): string {
  switch (status) {
    case "passed":
      return "border-emerald-500/40 bg-emerald-500/15 text-emerald-400";
    case "warning":
      return "border-amber-500/40 bg-amber-500/15 text-amber-400";
    default:
      return "border-rose-500/40 bg-rose-500/15 text-rose-400";
  }
}

export default function QualityPage() {
  const [scores, setScores] = useState<QualityScore[]>([]);
  const [runs, setRuns] = useState<QualityRun[]>([]);
  const [dataset, setDataset] = useState(""); // "" = all datasets
  const [scoresError, setScoresError] = useState<string | null>(null);
  const [runsError, setRunsError] = useState<string | null>(null);
  const [loadingRuns, setLoadingRuns] = useState(true);

  // Scores: poll; also refresh when the dataset filter changes (cheap).
  const loadScores = useCallback(async () => {
    try {
      const data = await fetchQualityScores();
      setScores(data);
      setScoresError(null);
    } catch (err) {
      setScoresError(messageOf(err));
    }
  }, []);

  const loadRuns = useCallback(async () => {
    setLoadingRuns(true);
    try {
      const data = await fetchQualityRuns({
        dataset: dataset || undefined,
        limit: RUN_LIMIT,
      });
      setRuns(data);
      setRunsError(null);
    } catch (err) {
      setRunsError(messageOf(err));
    } finally {
      setLoadingRuns(false);
    }
  }, [dataset]);

  usePoll(loadScores, POLL_MS);

  useEffect(() => {
    void loadRuns();
  }, [loadRuns]);

  const datasets = useMemo(
    () => [...new Set(scores.map((s) => s.dataset))].sort(),
    [scores],
  );

  return (
    <div className="space-y-6">
      {/* Score per dataset */}
      <section>
        <header className="mb-4 flex items-center justify-between">
          <div>
            <h2 className="text-base font-semibold text-slate-100">Data quality scores</h2>
            <p className="mt-1 text-sm text-slate-500">
              Composite score per dataset (passed checks / total checks).
            </p>
          </div>
        </header>

        {scoresError && scores.length === 0 && (
          <ErrorBanner
            className="mb-4"
            message={`Quality scores unavailable (${scoresError}).`}
            onRetry={() => void loadScores()}
          />
        )}

        {scores.length === 0 && !scoresError ? (
          <div className="rounded-lg border border-dashed border-slate-800 p-8 text-center text-sm text-slate-500">
            No quality scores yet - run the quality suite to populate them.
          </div>
        ) : (
          <div className="grid grid-cols-1 gap-4 md:grid-cols-2 2xl:grid-cols-3">
            {scores.map((s) => (
              <QualityGauge key={s.dataset} score={s} />
            ))}
          </div>
        )}
      </section>

      {/* Run history */}
      <section className="rounded-lg border border-slate-800 bg-slate-900">
        <header className="flex flex-wrap items-center gap-3 border-b border-slate-800 px-4 py-3">
          <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
            Check run history
          </h2>
          <select
            aria-label="Filter by dataset"
            value={dataset}
            onChange={(e) => setDataset(e.target.value)}
            className={selectClass}
          >
            <option value="">All datasets</option>
            {datasets.map((d) => (
              <option key={d} value={d}>
                {d}
              </option>
            ))}
          </select>
          {loadingRuns && (
            <span className="animate-pulse text-xs text-slate-500">loading...</span>
          )}
        </header>

        {runsError && (
          <ErrorBanner className="m-4" message={runsError} onRetry={() => void loadRuns()} />
        )}

        <div className="overflow-x-auto">
          <table className="w-full min-w-[720px] text-left text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-500">
                <th scope="col" className="px-4 py-2.5 font-medium">Checked at</th>
                <th scope="col" className="px-4 py-2.5 font-medium">Dataset</th>
                <th scope="col" className="px-4 py-2.5 font-medium">Check</th>
                <th scope="col" className="px-4 py-2.5 font-medium">Status</th>
                <th scope="col" className="px-4 py-2.5 text-right font-medium">Metric</th>
                <th scope="col" className="px-4 py-2.5 text-right font-medium">Threshold</th>
              </tr>
            </thead>
            <tbody>
              {runs.length === 0 ? (
                <tr>
                  <td colSpan={6} className="px-4 py-8 text-center text-sm text-slate-500">
                    No runs recorded{dataset ? ` for ${dataset}` : ""} yet.
                  </td>
                </tr>
              ) : (
                runs.map((r, index) => (
                  <tr
                    key={`${r.run_id}-${r.dataset}-${r.check_name}-${index}`}
                    className="border-b border-slate-800/60 last:border-0 hover:bg-slate-800/30"
                  >
                    <td className="whitespace-nowrap px-4 py-2.5 font-mono text-xs text-slate-400">
                      {fmtDateTime(r.checked_at)}
                    </td>
                    <td className="px-4 py-2.5 font-mono text-xs text-violet-300">{r.dataset}</td>
                    <td className="px-4 py-2.5 font-mono text-xs text-slate-300">{r.check_name}</td>
                    <td className="px-4 py-2.5">
                      <span
                        className={`rounded border px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wider ${statusBadge(r.status)}`}
                      >
                        {r.status}
                      </span>
                    </td>
                    <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-300">
                      {fmtMeasure(r.metric)}
                    </td>
                    <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-500">
                      {fmtMeasure(r.threshold)}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
