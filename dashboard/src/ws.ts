// WebSocket client for WS /v1/ws/stream (docs/DATA_CONTRACTS.md section 9).
// Pushes realtime metrics + alerts on a 2s tick.
// Auto-reconnects with exponential backoff (base from WS_RECONNECT_MS,
// default 2000 ms; vite.config.ts exposes WS_* via envPrefix).

import { getToken } from "./api";
import type { StreamFrame } from "./types";

const DEFAULT_WS_URL = "ws://localhost:8002/v1/ws/stream";
const MAX_BACKOFF_MS = 30_000;

function baseReconnectMs(): number {
  const raw = import.meta.env.WS_RECONNECT_MS as string | undefined;
  const parsed = raw ? Number.parseInt(raw, 10) : NaN;
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 2000;
}

// Build the stream URL with the JWT appended as a query parameter
// (the WS endpoint authenticates via ?token=... since browsers cannot send
// Authorization headers on the WebSocket handshake).
function streamUrl(): string {
  const base =
    (import.meta.env.VITE_WS_URL as string | undefined) ?? DEFAULT_WS_URL;
  const token = getToken();
  const sep = base.includes("?") ? "&" : "?";
  return token ? `${base}${sep}token=${encodeURIComponent(token)}` : base;
}

export interface StreamHandle {
  close(): void;
}

// Connect to the stream. onFrame is invoked for every parsed frame;
// onStatus reports connectivity for the header status dot.
// Returns close() which stops the stream and cancels reconnects.
export function connectStream(
  onFrame: (frame: StreamFrame) => void,
  onStatus?: (connected: boolean) => void,
): StreamHandle {
  let socket: WebSocket | null = null;
  let attempt = 0;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let closed = false;
  // Heartbeat state: the server pushes a metrics frame every ~2s, so any
  // inbound traffic proves liveness. If nothing arrives within STALE_MS we
  // force-close so onclose/onStatus(false) fire instead of showing "live"
  // forever on a half-open TCP connection.
  const STALE_MS = 10_000;
  let lastActivity = Date.now();
  let staleTimer: ReturnType<typeof setInterval> | null = null;

  function startStalenessWatch(): void {
    stopStalenessWatch();
    lastActivity = Date.now();
    staleTimer = setInterval(() => {
      if (closed || socket === null) return;
      if (Date.now() - lastActivity > STALE_MS) {
        socket.close(); // triggers onclose -> reconnect
      }
    }, 2_000);
  }

  function stopStalenessWatch(): void {
    if (staleTimer !== null) clearInterval(staleTimer);
    staleTimer = null;
  }

  function scheduleReconnect(): void {
    if (closed) return;
    // Exponential backoff: 2s, 4s, 8s, ... capped at 30s.
    const delay = Math.min(baseReconnectMs() * 2 ** attempt, MAX_BACKOFF_MS);
    attempt += 1;
    timer = setTimeout(connect, delay);
  }

  function connect(): void {
    if (closed) return;
    socket = new WebSocket(streamUrl());

    socket.onopen = () => {
      attempt = 0;
      onStatus?.(true);
      startStalenessWatch();
    };

    socket.onmessage = (event: MessageEvent) => {
      lastActivity = Date.now();
      if (typeof event.data !== "string") return;
      try {
        const frame = JSON.parse(event.data) as StreamFrame;
        onFrame(frame);
      } catch {
        // Ignore frames that are not the expected JSON envelope.
      }
    };

    socket.onclose = () => {
      stopStalenessWatch();
      onStatus?.(false);
      scheduleReconnect();
    };

    socket.onerror = () => {
      // The browser fires onclose after onerror; reconnect happens there.
      socket?.close();
    };
  }

  connect();

  return {
    close(): void {
      closed = true;
      if (timer !== null) clearTimeout(timer);
      timer = null;
      stopStalenessWatch();
      if (socket) {
        // Detach handlers so the intentional close does not trigger reconnect.
        socket.onclose = null;
        socket.onerror = null;
        socket.onmessage = null;
        socket.close();
        socket = null;
      }
      onStatus?.(false);
    },
  };
}
