import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// PulseStream dashboard dev server.
// Port 3000 (docs/DATA_CONTRACTS.md section 11); compose maps 3000:80 to the
// nginx container in production.
// envPrefix exposes both VITE_* and WS_* variables (WS_RECONNECT_MS) to the app.
export default defineConfig({
  plugins: [react()],
  envPrefix: ["VITE_", "WS_"],
  server: {
    port: 3000,
    host: true,
    strictPort: true,
  },
  preview: {
    port: 3000,
    host: true,
  },
});
