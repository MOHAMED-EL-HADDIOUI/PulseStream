// REST client for the PulseStream API (docs/DATA_CONTRACTS.md section 9).
// Base URL from VITE_API_URL (default http://localhost:8002, API port 8002).

import type {
  Anomaly,
  DlqRecord,
  LineageGraph,
  Overview,
  QualityRun,
  QualityScore,
  Snapshot,
  TokenResponse,
  WindowMetric,
} from "./types";

export const API_URL: string =
  (import.meta.env.VITE_API_URL as string | undefined) ?? "http://localhost:8002";

const TOKEN_KEY = "pul…oken";

// ---------------------------------------------------------------------------
// Token storage (OAuth2 password flow -> JWT, stored client-side)
// ---------------------------------------------------------------------------

export function getToken(): string | null {
  try {
    return localStorage.getItem(TOKEN_KEY);
  } catch {
    return null;
  }
}

export function setToken(token: string): void {
  localStorage.setItem(TOKEN_KEY, token);
}

export function clearToken(): void {
  try {
    localStorage.removeItem(TOKEN_KEY);
  } catch {
    // storage unavailable; nothing to clear
  }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

async function parseError(res: Response): Promise<ApiError> {
  let detail = `${res.status} ${res.statusText}`;
  try {
    const body = (await res.json()) as { detail?: unknown };
    if (typeof body.detail === "string") detail = body.detail;
  } catch {
    // non-JSON error body; keep the status line
  }
  return new ApiError(res.status, detail);
}

// ---------------------------------------------------------------------------
// Auth
// ---------------------------------------------------------------------------

// POST /auth/token - form-encoded username/password (OAuth2 password flow).
export async function login(
  username: string,
  password: string,
): Promise<TokenResponse> {
  const res = await fetch(`${API_URL}/auth/token`, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ username, password }),
  });
  if (!res.ok) throw await parseError(res);
  const data = (await res.json()) as TokenResponse;
  if (data.access_token) setToken(data.access_token);
  return data;
}

// ---------------------------------------------------------------------------
// Authenticated GET wrapper
// ---------------------------------------------------------------------------

export async function get<T>(path: string): Promise<T> {
  const token = getToken();
  const headers: Record<string, string> = {};
  if (token) headers.Authorization = `Bearer ${token}`;

  const res = await fetch(`${API_URL}${path}`, { headers });
  if (!res.ok) {
    if (res.status === 401) clearToken(); // expired/invalid -> auth gate redirects
    throw await parseError(res);
  }
  return (await res.json()) as T;
}

// ---------------------------------------------------------------------------
// Authenticated POST wrapper (JSON body, JSON response)
// ---------------------------------------------------------------------------

export async function post<T>(path: string): Promise<T> {
  const token = getToken();
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  if (token) headers.Authorization = `Bearer ${token}`;

  const res = await fetch(`${API_URL}${path}`, { method: "POST", headers });
  if (!res.ok) {
    if (res.status === 401) clearToken();
    throw await parseError(res);
  }
  return (await res.json()) as T;
}

// ---------------------------------------------------------------------------
// Query helpers
// ---------------------------------------------------------------------------

function withQuery(
  path: string,
  params: Record<string, string | number | undefined>,
): string {
  const qs = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== "") qs.set(key, String(value));
  }
  const q = qs.toString();
  return q ? `${path}?${q}` : path;
}

// ---------------------------------------------------------------------------
// Typed endpoint functions (names match section 9 paths)
// ---------------------------------------------------------------------------

// GET /v1/overview
export function fetchOverview(): Promise<Overview> {
  return get<Overview>("/v1/overview");
}

// GET /v1/metrics/realtime?region=&window=5s
export function fetchRealtimeMetrics(opts?: {
  region?: string;
  window?: string;
}): Promise<WindowMetric[]> {
  return get<WindowMetric[]>(
    withQuery("/v1/metrics/realtime", {
      region: opts?.region,
      window: opts?.window ?? "5s",
    }),
  );
}

// GET /v1/metrics/device/{device_id}?window=5m
export function fetchDeviceMetrics(
  deviceId: string,
  window = "5m",
): Promise<WindowMetric[]> {
  return get<WindowMetric[]>(
    withQuery(`/v1/metrics/device/${encodeURIComponent(deviceId)}`, { window }),
  );
}

// GET /v1/anomalies?since=&type=&severity=&limit=
export function fetchAnomalies(opts?: {
  since?: string;
  type?: string;
  severity?: string;
  limit?: number;
}): Promise<Anomaly[]> {
  return get<Anomaly[]>(
    withQuery("/v1/anomalies", {
      since: opts?.since,
      type: opts?.type,
      severity: opts?.severity,
      limit: opts?.limit,
    }),
  );
}

// GET /v1/anomalies/live - HTTP fallback for the Redis-pushed live feed.
export function fetchLiveAnomalies(limit = 50): Promise<Anomaly[]> {
  return get<Anomaly[]>(withQuery("/v1/anomalies/live", { limit }));
}

// GET /v1/quality/scores
export function fetchQualityScores(): Promise<QualityScore[]> {
  return get<QualityScore[]>("/v1/quality/scores");
}

// GET /v1/quality/runs?dataset=&limit=
export function fetchQualityRuns(opts?: {
  dataset?: string;
  limit?: number;
}): Promise<QualityRun[]> {
  return get<QualityRun[]>(
    withQuery("/v1/quality/runs", {
      dataset: opts?.dataset,
      limit: opts?.limit,
    }),
  );
}

// GET /v1/lineage/trace?node=...
export function fetchLineageTrace(node: string): Promise<LineageGraph> {
  return get<LineageGraph>(withQuery("/v1/lineage/trace", { node }));
}

// GET /v1/iceberg/snapshots?table=...
export function fetchSnapshots(table: string): Promise<Snapshot[]> {
  return get<Snapshot[]>(withQuery("/v1/iceberg/snapshots", { table }));
}

// GET /v1/dlq?stage=&limit=
export function fetchDlq(opts?: {
  stage?: string;
  limit?: number;
}): Promise<DlqRecord[]> {
  return get<DlqRecord[]>(
    withQuery("/v1/dlq", { stage: opts?.stage, limit: opts?.limit }),
  );
}
