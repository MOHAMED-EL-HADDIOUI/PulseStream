// Route table + auth gate.
// StreamProvider is mounted INSIDE the gate so the WebSocket handshake
// (ws.streamUrl) always has a JWT, and unmounts on logout which closes
// the socket.

import type { ReactElement } from "react";
import {
  BrowserRouter,
  Navigate,
  Route,
  Routes,
  useLocation,
} from "react-router-dom";

import Layout from "./components/Layout";
import Login from "./components/Login";
import ErrorBoundary from "./components/ErrorBoundary";
import { AuthProvider, useAuth } from "./context/AuthContext";
import { StreamProvider } from "./context/StreamContext";
import AnomaliesPage from "./pages/Anomalies";
import DlqPage from "./pages/Dlq";
import LineagePage from "./pages/Lineage";
import OverviewPage from "./pages/Overview";
import QualityPage from "./pages/Quality";
import RegionsPage from "./pages/Regions";

function RequireAuth({ children }: { children: ReactElement }) {
  const { token } = useAuth();
  const location = useLocation();
  if (!token) {
    return <Navigate to="/login" replace state={{ from: location }} />;
  }
  return children;
}

export default function App() {
  return (
    <ErrorBoundary>
      <AuthProvider>
        <BrowserRouter>
          <Routes>
            <Route path="/login" element={<Login />} />
            <Route
              element={
                <RequireAuth>
                  <StreamProvider>
                    <Layout />
                  </StreamProvider>
                </RequireAuth>
              }
            >
              <Route path="/" element={<OverviewPage />} />
              <Route path="/regions" element={<RegionsPage />} />
              <Route path="/anomalies" element={<AnomaliesPage />} />
              <Route path="/dlq" element={<DlqPage />} />
              <Route path="/quality" element={<QualityPage />} />
              <Route path="/lineage" element={<LineagePage />} />
            </Route>
            <Route path="*" element={<Navigate to="/" replace />} />
          </Routes>
        </BrowserRouter>
      </AuthProvider>
    </ErrorBoundary>
  );
}
