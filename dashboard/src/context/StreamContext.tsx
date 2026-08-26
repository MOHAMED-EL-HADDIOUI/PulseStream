// Stream context: owns the single WebSocket connection to /v1/ws/stream and
// fans frames out to the app.
//   - alerts: rolling live anomaly list (newest first, capped)
//   - metrics: latest WindowMetric values keyed by `${region}|${metric_name}`
//   - overview: latest overview push (if the API sends one; Overview also
//     polls REST itself)
//   - connected: live connection status for the header dot
//
// Mounted inside the auth gate so the token exists when the socket connects.

import {
  createContext,
  useContext,
  useEffect,
  useRef,
  useState,
} from "react";
import type { ReactNode } from "react";

import { alertToAnomaly } from "../lib/format";
import type { Anomaly, Overview, StreamFrame, WindowMetric } from "../types";
import { connectStream } from "../ws";
import type { StreamHandle } from "../ws";

const MAX_ALERTS = 100;

export type MetricMap = Record<string, WindowMetric>;

export function metricKey(region: string, metricName: string): string {
  return `${region}|${metricName}`;
}

interface StreamContextValue {
  connected: boolean;
  alerts: Anomaly[];
  metrics: MetricMap;
  liveOverview: Overview | null;
}

const StreamContext = createContext<StreamContextValue | null>(null);

export function StreamProvider({ children }: { children: ReactNode }) {
  const [connected, setConnected] = useState(false);
  const [alerts, setAlerts] = useState<Anomaly[]>([]);
  const [metrics, setMetrics] = useState<MetricMap>({});
  const [liveOverview, setLiveOverview] = useState<Overview | null>(null);

  const handleRef = useRef<StreamHandle | null>(null);

  useEffect(() => {
    const handle = connectStream(
      (frame: StreamFrame) => {
        if (frame.type === "alert") {
          const anomaly = alertToAnomaly(frame.alert);
          setAlerts((prev) => {
            if (prev.some((a) => a.alert_id === anomaly.alert_id)) return prev;
            return [anomaly, ...prev].slice(0, MAX_ALERTS);
          });
        } else if (frame.type === "metrics") {
          setMetrics((prev) => {
            const next: MetricMap = { ...prev };
            for (const m of frame.metrics) {
              next[metricKey(m.region, m.metric_name)] = m;
            }
            return next;
          });
        } else if (frame.type === "overview") {
          setLiveOverview(frame.overview);
        }
      },
      (isConnected: boolean) => setConnected(isConnected),
    );
    handleRef.current = handle;
    return () => {
      handle.close();
      handleRef.current = null;
    };
  }, []);

  return (
    <StreamContext.Provider value={{ connected, alerts, metrics, liveOverview }}>
      {children}
    </StreamContext.Provider>
  );
}

export function useStream(): StreamContextValue {
  const ctx = useContext(StreamContext);
  if (!ctx) throw new Error("useStream must be used within <StreamProvider>");
  return ctx;
}
