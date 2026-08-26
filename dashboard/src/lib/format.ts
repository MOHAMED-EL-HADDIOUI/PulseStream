// Small formatting + styling helpers shared across components and pages.
// ASCII only.

import type { Anomaly, StreamAlert } from "../types";

// ---------------------------------------------------------------------------
// Number / time formatting
// ---------------------------------------------------------------------------

export function fmtNum(
  value: number | null | undefined,
  digits = 0,
): string {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return "--";
  }
  return value.toLocaleString("en-US", {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  });
}

// fraction (0..1) -> "97.8%"
export function fmtPct(
  fraction: number | null | undefined,
  digits = 1,
): string {
  if (fraction === null || fraction === undefined || !Number.isFinite(fraction)) {
    return "--";
  }
  return `${(fraction * 100).toFixed(digits)}%`;
}

// Measure values from quality checks: rates can be tiny, use exponent form.
export function fmtMeasure(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return "--";
  }
  if (value !== 0 && Math.abs(value) < 0.01) return value.toExponential(2);
  return value.toFixed(3);
}

function toMillis(value: string | number | null | undefined): number | null {
  if (value === null || value === undefined) return null;
  const ms = typeof value === "number" ? value : Date.parse(value);
  return Number.isFinite(ms) ? ms : null;
}

// "3s ago" / "4m ago" / "2h ago" / "3d ago"
export function timeAgo(value: string | number | null | undefined): string {
  const ms = toMillis(value);
  if (ms === null) return "--";
  const diff = Date.now() - ms;
  if (diff < 0) return "just now";
  const sec = Math.floor(diff / 1000);
  if (sec < 60) return `${sec}s ago`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m ago`;
  const hr = Math.floor(min / 60);
  if (hr < 24) return `${hr}h ago`;
  return `${Math.floor(hr / 24)}d ago`;
}

// "2026-08-17 14:03:22" (UTC, ops-console convention)
export function fmtDateTime(value: string | number | null | undefined): string {
  const ms = toMillis(value);
  if (ms === null) return "--";
  return new Date(ms).toISOString().slice(0, 19).replace("T", " ");
}

// ---------------------------------------------------------------------------
// Error helper
// ---------------------------------------------------------------------------

export function messageOf(err: unknown): string {
  // Duck-typed ApiError (avoids a circular import with api.ts).
  const status =
    err instanceof Error && "status" in err && typeof (err as { status?: unknown }).status === "number"
      ? ((err as { status: number }).status)
      : null;
  if (status !== null) {
    // Human-friendly mapping for the common failure classes.
    if (status === 401) return "Session expired - sign in again";
    if (status === 403) return "Your role does not allow this action";
    if (status >= 500) return `Server error (${status})`;
  }
  if (err instanceof TypeError) {
    // fetch() network failure: refused connection, CORS, offline...
    return "API unreachable - is the backend running?";
  }
  if (err instanceof Error) return err.message;
  return String(err);
}

// ---------------------------------------------------------------------------
// Anomaly styling
// ---------------------------------------------------------------------------

// Badge classes per severity (see design system: rose = critical,
// amber = warning/high, sky = info/medium, slate = low).
export function severityBadgeClass(severity: string): string {
  switch (severity) {
    case "critical":
      return "border-rose-500/40 bg-rose-500/15 text-rose-400";
    case "high":
      return "border-amber-500/40 bg-amber-500/15 text-amber-400";
    case "medium":
      return "border-sky-500/40 bg-sky-500/15 text-sky-400";
    default:
      return "border-slate-500/40 bg-slate-500/15 text-slate-300";
  }
}

export function severityDotClass(severity: string): string {
  switch (severity) {
    case "critical":
      return "bg-rose-500";
    case "high":
      return "bg-amber-400";
    case "medium":
      return "bg-sky-400";
    default:
      return "bg-slate-500";
  }
}

// SECURITY_ANOMALY -> "security anomaly"
export function typeLabel(type: string): string {
  return type.toLowerCase().replace(/_/g, " ");
}

// ---------------------------------------------------------------------------
// Wire conversion
// ---------------------------------------------------------------------------

// WebSocket alerts carry epoch-ms timestamps (Avro timestamp-millis); the
// REST Anomaly shape uses ISO strings. Normalize to the REST shape so both
// sources render through the same components.
export function alertToAnomaly(alert: StreamAlert): Anomaly {
  return {
    alert_id: alert.alert_id,
    anomaly_type: alert.anomaly_type,
    severity: alert.severity,
    entity_type: alert.entity_type,
    entity_id: alert.entity_id,
    region: alert.region,
    score: alert.score,
    details: alert.details,
    event_time: new Date(alert.event_time).toISOString(),
    detected_at: new Date(alert.detected_at).toISOString(),
  };
}
