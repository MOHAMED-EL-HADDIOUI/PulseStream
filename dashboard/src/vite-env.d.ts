/// <reference types="vite/client" />

// Environment variables used by the dashboard (see docs/DATA_CONTRACTS.md section 10):
//   VITE_API_URL      REST base URL, default http://localhost:8002
//   VITE_WS_URL       WebSocket base URL, default ws://localhost:8002/v1/ws/stream
//   WS_RECONNECT_MS   reconnect base delay in ms (Vite only exposes VITE_* by default;
//                     vite.config.ts sets envPrefix: ["VITE_", "WS_"])
//
// import.meta.env is typed as Record<string, any> by vite/client, so no extra
// interface is required and strict-mode access stays clean.
export {};
