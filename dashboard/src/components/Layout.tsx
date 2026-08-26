// App shell: sidebar navigation + header with live connection status dot.
// Dark ops-console: slate-950 canvas, slate-900 cards, slate-800 borders.
// Below md the sidebar collapses into an overlay drawer behind a hamburger.

import { useEffect, useState } from "react";
import { NavLink, Outlet, useLocation, useNavigate } from "react-router-dom";

import { useAuth } from "../context/AuthContext";
import { useStream } from "../context/StreamContext";

const NAV_ITEMS: Array<{ to: string; label: string; icon: string }> = [
  { to: "/", label: "Overview", icon: "M3 12l9-9 9 9M5 10v10a1 1 0 001 1h3a1 1 0 001-1v-4a1 1 0 011-1h2a1 1 0 011 1v4a1 1 0 001 1h3a1 1 0 001-1V10" },
  { to: "/regions", label: "Regions", icon: "M3.055 11H5a2 2 0 012 2v1a2 2 0 002 2 2 2 0 012 2v2.945M8 3.935V5.5A2.5 2.5 0 0010.5 8h.5a2 2 0 012 2 2 2 0 104 0 2 2 0 012-2h1.064M15 20.488V18a2 2 0 012-2h3.064M21 12a9 9 0 11-18 0 9 9 0 0118 0z" },
  { to: "/anomalies", label: "Anomalies", icon: "M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-3L13.732 4c-.77-1.333-2.694-1.333-3.464 0L3.34 16c-.77 1.333.192 3 1.732 3z" },
  { to: "/dlq", label: "DLQ", icon: "M20 13V6a2 2 0 00-2-2H6a2 2 0 00-2 2v7m16 0v5a2 2 0 01-2 2H6a2 2 0 01-2-2v-5m16 0h-2.586a1 1 0 00-.707.293l-2.414 2.414a1 1 0 01-.707.293h-3.172a1 1 0 01-.707-.293l-2.414-2.414A1 1 0 006.586 13H4" },
  { to: "/quality", label: "Quality", icon: "M9 12l2 2 4-4m5.618-4.016A11.955 11.955 0 0112 2.944a11.955 11.955 0 01-8.618 3.04A12.02 12.02 0 003 9c0 5.591 3.824 10.29 9 11.622 5.176-1.332 9-6.031 9-11.622 0-1.042-.133-2.052-.382-3.016z" },
  { to: "/lineage", label: "Lineage", icon: "M13 10V3L4 14h7v7l9-11h-7z" },
];

/** Browser-tab title per route (screen readers + tab users). */
const ROUTE_TITLES: Record<string, string> = {
  "/": "Overview",
  "/regions": "Regions",
  "/anomalies": "Anomalies",
  "/dlq": "Dead Letter Queue",
  "/quality": "Data Quality",
  "/lineage": "Lineage",
};

function ConnectionStatus() {
  const { connected } = useStream();
  return (
    <div
      className="flex items-center gap-2 rounded-md border border-slate-800 bg-slate-900 px-3 py-1.5"
      title={connected ? "Live stream connected" : "Live stream disconnected"}
    >
      <span className="relative flex h-2.5 w-2.5">
        {connected && (
          <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-emerald-400 opacity-60 motion-reduce:hidden" />
        )}
        <span
          className={`relative inline-flex h-2.5 w-2.5 rounded-full ${
            connected ? "bg-emerald-400" : "bg-rose-500"
          }`}
        />
      </span>
      <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
        {connected ? "live" : "offline"}
      </span>
    </div>
  );
}

export default function Layout() {
  const { logout } = useAuth();
  const navigate = useNavigate();
  const location = useLocation();
  const [drawerOpen, setDrawerOpen] = useState(false);

  // Close the mobile drawer on navigation + update the tab title.
  useEffect(() => {
    setDrawerOpen(false);
    const title = ROUTE_TITLES[location.pathname];
    document.title = title ? `${title} | PulseStream` : "PulseStream";
  }, [location.pathname]);

  const navLinks = (
    <nav className="flex-1 space-y-1 px-3 py-4" aria-label="Primary">
      {NAV_ITEMS.map((item) => (
        <NavLink
          key={item.to}
          to={item.to}
          end={item.to === "/"}
          onClick={() => setDrawerOpen(false)}
          className={({ isActive }) =>
            `flex items-center gap-3 rounded-md px-3 py-2 text-sm font-medium transition-colors ${
              isActive
                ? "bg-slate-800/80 text-slate-100 ring-1 ring-inset ring-slate-700"
                : "text-slate-400 hover:bg-slate-900 hover:text-slate-200"
            }`
          }
        >
          <svg aria-hidden="true" focusable="false" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" className="h-4 w-4 shrink-0">
            <path strokeLinecap="round" strokeLinejoin="round" d={item.icon} />
          </svg>
          {item.label}
        </NavLink>
      ))}
    </nav>
  );

  const brand = (
    <div className="flex items-center gap-2.5 border-b border-slate-800 px-5 py-5">
      <div className="flex h-8 w-8 items-center justify-center rounded-md bg-emerald-500/15 ring-1 ring-inset ring-emerald-500/40">
        <svg aria-hidden="true" focusable="false" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" className="h-4 w-4 text-emerald-400">
          <path strokeLinecap="round" strokeLinejoin="round" d="M22 12h-4l-3 9L9 3l-3 9H2" />
        </svg>
      </div>
      <div>
        <div className="text-sm font-semibold tracking-wide text-slate-100">PulseStream</div>
        <div className="text-[10px] uppercase tracking-widest text-slate-500">ops console</div>
      </div>
    </div>
  );

  return (
    <div className="flex h-full min-h-screen">
      {/* Skip link: first tab stop jumps straight to content */}
      <a
        href="#main-content"
        className="sr-only focus:not-sr-only focus:absolute focus:left-3 focus:top-3 focus:z-50 focus:rounded-md focus:bg-emerald-500 focus:px-3 focus:py-2 focus:text-sm focus:font-semibold focus:text-slate-950"
      >
        Skip to content
      </a>

      {/* Desktop sidebar */}
      <aside className="hidden w-56 shrink-0 flex-col border-r border-slate-800 bg-slate-950 md:flex">
        {brand}
        {navLinks}
        <div className="border-t border-slate-800 px-5 py-4 text-[10px] uppercase tracking-widest text-slate-400">
          v1 / port 8002
        </div>
      </aside>

      {/* Mobile drawer + backdrop */}
      {drawerOpen && (
        <div className="fixed inset-0 z-40 md:hidden" role="dialog" aria-modal="true" aria-label="Navigation menu">
          <button
            type="button"
            aria-label="Close menu"
            onClick={() => setDrawerOpen(false)}
            className="absolute inset-0 h-full w-full bg-black/60"
          />
          <aside className="absolute left-0 top-0 flex h-full w-56 flex-col border-r border-slate-800 bg-slate-950 shadow-xl">
            {brand}
            {navLinks}
          </aside>
        </div>
      )}

      {/* Main column */}
      <div className="flex min-w-0 flex-1 flex-col">
        <header className="flex items-center justify-between border-b border-slate-800 bg-slate-950/90 px-4 py-3 sm:px-6">
          <div className="flex items-center gap-3">
            <button
              type="button"
              aria-label="Open navigation menu"
              aria-expanded={drawerOpen}
              onClick={() => setDrawerOpen(true)}
              className="rounded-md border border-slate-800 bg-slate-900 p-2 text-slate-300 hover:text-slate-100 md:hidden"
            >
              <svg aria-hidden="true" focusable="false" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" className="h-4 w-4">
                <path strokeLinecap="round" strokeLinejoin="round" d="M4 6h16M4 12h16M4 18h16" />
              </svg>
            </button>
            <h1 className="text-sm font-semibold uppercase tracking-widest text-slate-300">
              Real-time operations
            </h1>
          </div>
          <div className="flex items-center gap-3">
            <ConnectionStatus />
            <button
              type="button"
              onClick={() => {
                logout();
                navigate("/login");
              }}
              className="rounded-md border border-slate-800 bg-slate-900 px-3 py-1.5 text-xs font-medium text-slate-300 transition-colors hover:border-slate-700 hover:text-slate-100"
            >
              Log out
            </button>
          </div>
        </header>

        <main id="main-content" className="min-w-0 flex-1 overflow-y-auto px-4 py-6 sm:px-6">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
