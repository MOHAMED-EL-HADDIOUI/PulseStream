// PulseStream dashboard TypeScript types.
//
// Field names mirror docs/DATA_CONTRACTS.md exactly:
//   - section 9  (REST API: overview, metrics, anomalies, quality, lineage,
//     dlq, snapshots, auth)
//   - section 4  (Postgres DDL: quality_scores, quality_results,
//     anomaly_incidents, lineage_edges, dlq_records)
//   - contracts/schemas/*.avsc (WindowMetric, AnomalyAlert, DeadLetterRecord)
//
// Timestamp convention:
//   - REST JSON responses serialize DB timestamps as ISO-8601 strings.
//   - WebSocket frames carry Avro logicalType timestamp-millis (epoch ms).

// ---------------------------------------------------------------------------
// Auth (POST /auth/token, OAuth2 password flow)
// ---------------------------------------------------------------------------

export interface TokenResponse {
  access_token: string;
  token_type: string;
}

// ---------------------------------------------------------------------------
// GET /v1/overview
// events/sec, active devices, open anomalies, quality score, kafka lag.
// ---------------------------------------------------------------------------

export interface Overview {
  events_per_sec: number;
  active_devices: number;
  open_anomalies: number;
  quality_score: number; // 0..1
  kafka_lag: number;
  // Extended ops KPIs shown on the Overview KPI row (observability pane in
  // Project.txt). Optional: the contract only guarantees the five above.
  processing_lag_sec?: number;
  failed_rate?: number; // fraction of failed records, 0..1
  active_pipelines?: number;
}

// ---------------------------------------------------------------------------
// GET /v1/metrics/realtime  &  GET /v1/metrics/device/{device_id}
// WindowMetric per contracts/schemas/WindowMetric-v1.avsc (epoch ms times).
// ---------------------------------------------------------------------------

export interface WindowMetric {
  window_start: number; // epoch ms
  window_end: number; // epoch ms
  window_size: string; // "5s" | "5m" | "1h"
  device_id: string | null; // null for region-level rollups
  region: string;
  metric_name: string; // avg_temperature | avg_humidity | avg_vibration | event_count | error_count
  metric_value: number;
  event_count: number;
  late_events: number;
  computed_at: number; // epoch ms
}

// ---------------------------------------------------------------------------
// GET /v1/anomalies  (Postgres anomaly_incidents mirror)
// Matches AnomalyAlert Avro fields; REST returns ISO timestamps.
// ---------------------------------------------------------------------------

export type AnomalySeverity = "low" | "medium" | "high" | "critical";

export type AnomalyType =
  | "SECURITY_ANOMALY"
  | "PREDICTED_EQUIPMENT_FAILURE"
  | "SENSOR_SPIKE"
  | "ML_ANOMALY"
  | "FRAUD_SUSPECT";

export interface Anomaly {
  alert_id: string; // alr_<ulid>
  anomaly_type: AnomalyType | string;
  severity: AnomalySeverity | string;
  entity_type: string; // device | customer | service | region
  entity_id: string;
  region: string | null;
  score: number | null; // ML anomaly score 0..1 when applicable
  details: string | null; // JSON string
  event_time: string; // ISO-8601
  detected_at: string; // ISO-8601
}

// ---------------------------------------------------------------------------
// GET /v1/quality/scores  (quality_scores rollup table)
// ---------------------------------------------------------------------------

export interface QualityScore {
  dataset: string;
  score: number; // 0..1
  checks_total: number;
  checks_passed: number;
  updated_at: string; // ISO-8601
}

// ---------------------------------------------------------------------------
// GET /v1/quality/runs  (quality_results rows)
// ---------------------------------------------------------------------------

export type QualityStatus = "passed" | "warning" | "failed" | string;

export interface QualityRun {
  run_id: string;
  dataset: string;
  check_name: string;
  status: QualityStatus;
  metric: number | null;
  threshold: number | null;
  details: Record<string, unknown> | null;
  checked_at: string; // ISO-8601
}

// ---------------------------------------------------------------------------
// GET /v1/lineage/trace?node=...  (lineage_edges table)
// ---------------------------------------------------------------------------

export type LineageKind =
  | "derives"
  | "filters"
  | "aggregates"
  | "serves"
  | "emits"
  | "mirrors"
  | string;

export interface LineageEdge {
  upstream: string;
  downstream: string;
  job: string;
  kind: LineageKind;
}

export interface LineageGraph {
  node: string; // the traced node
  edges: LineageEdge[]; // recursive upstream graph
}

// ---------------------------------------------------------------------------
// GET /v1/iceberg/snapshots?table=...
// ---------------------------------------------------------------------------

export interface Snapshot {
  snapshot_id: string;
  parent_id: string | null;
  committed_at: string; // ISO-8601
  operation: string; // append | overwrite | delete | replace
  summary: Record<string, string> | null;
}

// ---------------------------------------------------------------------------
// GET /v1/dlq  (DeadLetterRecord / dlq_records table)
// ---------------------------------------------------------------------------

export type FailureStage = "schema" | "quality" | "enrichment" | "sink" | string;

export type FailureReason =
  | "MISSING_REQUIRED_FIELD"
  | "OUT_OF_RANGE"
  | "UNKNOWN_DEVICE"
  | "FUTURE_TIMESTAMP"
  | "DUPLICATE_EVENT"
  | "SCHEMA_DESERIALIZATION_ERROR"
  | "MALFORMED_PAYLOAD"
  | "SCHEMA_VIOLATION"
  | "NULL_RATE_EXCEEDED"
  | "QUALITY_CHECK_FAILED"
  | string;

export interface DlqRecord {
  dlq_id: string; // dlq_<ulid>
  source_topic: string;
  original_key: string | null;
  failure_stage: FailureStage;
  failure_reason: FailureReason;
  details: string | null; // JSON string
  payload: string | null; // original record as JSON string
  failed_at: string; // ISO-8601
  reprocessed_at?: string | null;
  reprocessed_by?: string | null;
}

// ---------------------------------------------------------------------------
// WS /v1/ws/stream  (2s tick; realtime metrics + alerts push)
// ---------------------------------------------------------------------------

// A live alert pushed over the wire is the AnomalyAlert Avro record:
// same fields as Anomaly but with epoch-ms timestamps.
export interface StreamAlert {
  alert_id: string;
  anomaly_type: string;
  severity: string;
  entity_type: string;
  entity_id: string;
  region: string | null;
  score: number | null;
  details: string | null;
  event_time: number; // epoch ms
  detected_at: number; // epoch ms
}

export interface StreamMetricsFrame {
  type: "metrics";
  metrics: WindowMetric[];
}

export interface StreamAlertFrame {
  type: "alert";
  alert: StreamAlert;
}

export interface StreamOverviewFrame {
  type: "overview";
  overview: Overview;
}

export type StreamFrame =
  | StreamMetricsFrame
  | StreamAlertFrame
  | StreamOverviewFrame;
