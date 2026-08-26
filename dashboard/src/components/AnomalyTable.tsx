// Anomaly history table with type/severity filters + click-to-expand details.
// The filters are controlled via props so the parent page can drive fetches
// against GET /v1/anomalies?since=&type=&severity=&limit=.

import { Fragment, useState } from "react";

import type { Anomaly } from "../types";

import {
  fmtDateTime,
  fmtNum,
  severityBadgeClass,
  typeLabel,
} from "../lib/format";
import { selectClass } from "../lib/ui";

const ANOMALY_TYPES = [
  "SECURITY_ANOMALY",
  "PREDICTED_EQUIPMENT_FAILURE",
  "SENSOR_SPIKE",
  "ML_ANOMALY",
  "FRAUD_SUSPECT",
];

const SEVERITIES = ["low", "medium", "high", "critical"];

export interface AnomalyFilters {
  type: string; // "" = all
  severity: string; // "" = all
}

interface AnomalyTableProps {
  anomalies: Anomaly[];
  filters: AnomalyFilters;
  onFiltersChange: (filters: AnomalyFilters) => void;
  loading?: boolean;
  emptyText?: string;
}

export default function AnomalyTable({
  anomalies,
  filters,
  onFiltersChange,
  loading = false,
  emptyText = "No anomalies match the current filters.",
}: AnomalyTableProps) {
  const [expandedId, setExpandedId] = useState<string | null>(null);

  return (
    <div className="rounded-lg border border-slate-800 bg-slate-900">
      {/* Filters */}
      <div className="flex flex-wrap items-center gap-3 border-b border-slate-800 px-4 py-3">
        <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
          Filters
        </span>
        <select
          aria-label="Filter by anomaly type"
          value={filters.type}
          onChange={(e) => onFiltersChange({ ...filters, type: e.target.value })}
          className={selectClass}
        >
          <option value="">All types</option>
          {ANOMALY_TYPES.map((t) => (
            <option key={t} value={t}>
              {typeLabel(t)}
            </option>
          ))}
        </select>
        <select
          aria-label="Filter by severity"
          value={filters.severity}
          onChange={(e) => onFiltersChange({ ...filters, severity: e.target.value })}
          className={selectClass}
        >
          <option value="">All severities</option>
          {SEVERITIES.map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
        {loading && (
          <span className="animate-pulse text-xs text-slate-500">loading...</span>
        )}
      </div>

      {/* Table */}
      <div className="overflow-x-auto">
        <table className="w-full min-w-[760px] text-left text-sm">
          <thead>
            <tr className="border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-500">
              <th scope="col" className="px-4 py-2.5 font-medium">Detected</th>
              <th scope="col" className="px-4 py-2.5 font-medium">Type</th>
              <th scope="col" className="px-4 py-2.5 font-medium">Severity</th>
              <th scope="col" className="px-4 py-2.5 font-medium">Entity</th>
              <th scope="col" className="px-4 py-2.5 font-medium">Region</th>
              <th scope="col" className="px-4 py-2.5 text-right font-medium">Score</th>
            </tr>
          </thead>
          <tbody>
            {anomalies.length === 0 ? (
              <tr>
                <td colSpan={6} className="px-4 py-8 text-center text-sm text-slate-500">
                  {emptyText}
                </td>
              </tr>
            ) : (
              anomalies.map((a) => (
                <Fragment key={a.alert_id}>
                  <tr
                    className={`cursor-pointer border-b border-slate-800/60 hover:bg-slate-800/30 ${
                      expandedId === a.alert_id ? "bg-slate-800/30" : ""
                    } ${a.details ? "" : "last:border-0"}`}
                    onClick={() =>
                      setExpandedId(expandedId === a.alert_id ? null : a.alert_id)
                    }
                  >
                    <td className="whitespace-nowrap px-4 py-2.5 font-mono text-xs text-slate-400">
                      {fmtDateTime(a.detected_at)}
                    </td>
                    <td className="px-4 py-2.5 text-slate-200">{typeLabel(a.anomaly_type)}</td>
                    <td className="px-4 py-2.5">
                      <span
                        className={`rounded border px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wider ${severityBadgeClass(a.severity)}`}
                      >
                        {a.severity}
                      </span>
                    </td>
                    <td className="px-4 py-2.5 font-mono text-xs text-slate-300">
                      {a.entity_type}: {a.entity_id}
                    </td>
                    <td className="px-4 py-2.5 text-slate-400">{a.region ?? "--"}</td>
                    <td className="px-4 py-2.5 text-right font-mono text-xs text-slate-300">
                      {a.score !== null && a.score !== undefined ? fmtNum(a.score, 2) : "--"}
                    </td>
                  </tr>
                  {expandedId === a.alert_id && (
                    <tr className="border-b border-slate-800/60 last:border-0">
                      <td colSpan={6} className="bg-slate-950/60 px-4 py-3">
                        {a.details ? (
                          <pre
                            aria-label="Anomaly details"
                            className="max-h-48 overflow-auto rounded-md bg-slate-950 p-3 text-[11px] leading-relaxed text-slate-400"
                          >
                            {(() => {
                              try {
                                return JSON.stringify(JSON.parse(a.details), null, 2);
                              } catch {
                                return a.details;
                              }
                            })()}
                          </pre>
                        ) : (
                          <span className="text-xs text-slate-500">No details recorded.</span>
                        )}
                      </td>
                    </tr>
                  )}
                </Fragment>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
