// DLQ browser: dead-letter records with stage filter, payload inspection
// and admin reprocess. Backed by GET /v1/dlq + POST /v1/dlq/{id}/reprocess.

import { Fragment, useCallback, useEffect, useMemo, useState } from "react";

import ErrorBanner from "../components/ErrorBanner";
import { fetchDlq, post } from "../api";
import { fmtDateTime, messageOf } from "../lib/format";
import type { DlqRecord } from "../types";

const STAGES = ["schema", "quality", "enrichment", "sink"] as const;

const reasonBadge: Record<string, string> = {
  MISSING_REQUIRED_FIELD: "border-amber-500/40 text-amber-400",
  OUT_OF_RANGE: "border-amber-500/40 text-amber-400",
  FUTURE_TIMESTAMP: "border-sky-500/40 text-sky-400",
  DUPLICATE_EVENT: "border-slate-600 text-slate-300",
  SCHEMA_DESERIALIZATION_ERROR: "border-rose-500/40 text-rose-400",
  MALFORMED_PAYLOAD: "border-rose-500/40 text-rose-400",
  SCHEMA_VIOLATION: "border-rose-500/40 text-rose-400",
};

function ReasonBadge({ reason }: { reason: string }) {
  return (
    <span
      className={`rounded border px-1.5 py-0.5 font-mono text-[10px] uppercase tracking-wider ${
        reasonBadge[reason] ?? "border-slate-600 text-slate-300"
      }`}
    >
      {reason}
    </span>
  );
}

export default function DlqPage() {
  const [records, setRecords] = useState<DlqRecord[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [stage, setStage] = useState("");
  const [expanded, setExpanded] = useState<string | null>(null);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const data = await fetchDlq({
        stage: stage || undefined,
        limit: 200,
      });
      setRecords(data);
      setError(null);
    } catch (err) {
      setError(messageOf(err));
    } finally {
      setLoading(false);
    }
  }, [stage]);

  useEffect(() => {
    void load();
  }, [load]);

  const counts = useMemo(() => {
    const byStage: Record<string, number> = {};
    for (const r of records ?? []) {
      byStage[r.failure_stage] = (byStage[r.failure_stage] ?? 0) + 1;
    }
    return byStage;
  }, [records]);

  async function reprocess(dlqId: string) {
    setBusyId(dlqId);
    setActionError(null);
    try {
      await post(`/v1/dlq/${dlqId}/reprocess`);
      await load();
    } catch (err) {
      setActionError(messageOf(err));
    } finally {
      setBusyId(null);
    }
  }

  return (
    <div className="space-y-6">
      <header className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="text-base font-semibold text-slate-100">Dead letter queue</h2>
          <p className="mt-1 text-sm text-slate-500">
            Records rejected downstream. Reprocessing republishes the original payload to its
            source topic (admin only).
          </p>
        </div>
        <select
          aria-label="Filter by failure stage"
          value={stage}
          onChange={(e) => setStage(e.target.value)}
          className="rounded-md border border-slate-800 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-200 outline-none focus:border-sky-500/60"
        >
          <option value="">All stages</option>
          {STAGES.map((s) => (
            <option key={s} value={s}>
              {s} ({counts[s] ?? 0})
            </option>
          ))}
        </select>
      </header>

      {actionError && (
        <ErrorBanner tone="danger" message={`Reprocess failed: ${actionError}`} />
      )}

      {error && (
        <ErrorBanner message={`DLQ unavailable (${error}).`} onRetry={() => void load()} />
      )}

      <section className="rounded-lg border border-slate-800 bg-slate-900">
        <div className="overflow-x-auto">
          <table className="w-full min-w-[860px] text-left text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-500">
                <th scope="col" className="px-4 py-2.5 font-medium">Failed at</th>
                <th scope="col" className="px-4 py-2.5 font-medium">Source topic</th>
                <th scope="col" className="px-4 py-2.5 font-medium">Reason</th>
                <th scope="col" className="px-4 py-2.5 font-medium">Key</th>
                <th scope="col" className="px-4 py-2.5 font-medium">Status</th>
                <th scope="col" className="px-4 py-2.5 text-right font-medium">Actions</th>
              </tr>
            </thead>
            <tbody>
              {loading && (
                <tr>
                  <td colSpan={6} className="px-4 py-6 animate-pulse text-center text-slate-500">
                    loading...
                  </td>
                </tr>
              )}
              {!loading && records && records.length === 0 && (
                <tr>
                  <td colSpan={6} className="px-4 py-6 text-center text-slate-500">
                    Dead letter queue is empty - nothing has failed validation.
                  </td>
                </tr>
              )}
              {!loading &&
                records?.map((r) => (
                  <Fragment key={r.dlq_id}>
                    <tr
                      className="cursor-pointer border-b border-slate-800/60 hover:bg-slate-800/30"
                      onClick={() => setExpanded(expanded === r.dlq_id ? null : r.dlq_id)}
                    >
                      <td className="px-4 py-2.5 font-mono text-xs text-slate-400">
                        {fmtDateTime(r.failed_at)}
                      </td>
                      <td className="px-4 py-2.5 font-mono text-xs">{r.source_topic}</td>
                      <td className="px-4 py-2.5">
                        <ReasonBadge reason={r.failure_reason} />
                      </td>
                      <td className="max-w-[180px] truncate px-4 py-2.5 font-mono text-xs text-slate-400">
                        {r.original_key ?? "-"}
                      </td>
                      <td className="px-4 py-2.5 text-xs">
                        {r.reprocessed_at ? (
                          <span className="text-emerald-400">reprocessed</span>
                        ) : (
                          <span className="text-slate-400">pending</span>
                        )}
                      </td>
                      <td className="px-4 py-2.5 text-right">
                        {!r.reprocessed_at && (
                          <button
                            type="button"
                            disabled={busyId === r.dlq_id}
                            onClick={(e) => {
                              e.stopPropagation();
                              void reprocess(r.dlq_id);
                            }}
                            className="rounded-md border border-slate-700 bg-slate-950 px-2.5 py-1 text-xs font-medium text-slate-200 hover:border-emerald-500/60 hover:text-emerald-400 disabled:cursor-not-allowed disabled:opacity-60"
                          >
                            {busyId === r.dlq_id ? "..." : "Reprocess"}
                          </button>
                        )}
                      </td>
                    </tr>
                    {expanded === r.dlq_id && (
                      <tr className="border-b border-slate-800/60">
                        <td colSpan={6} className="bg-slate-950/60 px-4 py-3">
                          <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
                            <pre className="overflow-x-auto rounded-md bg-slate-950 p-3 text-[11px] leading-relaxed text-slate-400">
                              details: {r.details ?? "none"}
                            </pre>
                            <pre className="overflow-x-auto rounded-md bg-slate-950 p-3 text-[11px] leading-relaxed text-slate-400">
                              payload:{" "}
                              {(() => {
                                try {
                                  return JSON.stringify(JSON.parse(r.payload ?? ""), null, 2);
                                } catch {
                                  return "<not JSON> (see raw record)";
                                }
                              })()}
                            </pre>
                          </div>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                ))}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
