// Login screen: OAuth2 password flow against POST /auth/token.

import { useState } from "react";
import type { FormEvent } from "react";
import { useLocation, useNavigate } from "react-router-dom";

import { useAuth } from "../context/AuthContext";
import { messageOf } from "../lib/format";

import { inputClass } from "../lib/ui";

export default function Login() {
  const { login } = useAuth();
  const navigate = useNavigate();
  const location = useLocation();

  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  async function onSubmit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (busy) return;
    setBusy(true);
    setError(null);
    try {
      await login(username, password);
      // Return to the page that triggered the auth redirect when present.
      const from =
        (location.state as { from?: { pathname?: string } } | null)?.from?.pathname ?? "/";
      // Only allow internal paths to avoid open redirects.
      navigate(from.startsWith("/") ? from : "/", { replace: true });
    } catch (err) {
      setError(messageOf(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="flex min-h-screen items-center justify-center bg-slate-950 px-4">
      <div className="w-full max-w-sm">
        <div className="mb-6 flex flex-col items-center gap-2 text-center">
          <div className="flex h-11 w-11 items-center justify-center rounded-lg bg-emerald-500/15 ring-1 ring-inset ring-emerald-500/40">
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" className="h-5 w-5 text-emerald-400">
              <path strokeLinecap="round" strokeLinejoin="round" d="M22 12h-4l-3 9L9 3l-3 9H2" />
            </svg>
          </div>
          <h1 className="text-lg font-semibold tracking-wide text-slate-100">PulseStream</h1>
          <p className="text-xs uppercase tracking-widest text-slate-500">
            real-time operations console
          </p>
        </div>

        <form
          onSubmit={onSubmit}
          className="rounded-lg border border-slate-800 bg-slate-900 p-6 shadow-xl shadow-black/40"
        >
          <label className="mb-4 block">
            <span className="mb-1.5 block text-xs font-medium uppercase tracking-wider text-slate-400">
              Username
            </span>
            <input
              type="text"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
              placeholder="viewer"
              autoComplete="username"
              autoFocus
              required
              className={inputClass}
            />
          </label>

          <label className="mb-5 block">
            <span className="mb-1.5 block text-xs font-medium uppercase tracking-wider text-slate-400">
              Password
            </span>
            <input
              type="password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              placeholder="********"
              autoComplete="current-password"
              required
              className={inputClass}
            />
          </label>

          {error && (
            <div
              role="alert"
              className="mb-4 rounded-md border border-rose-500/40 bg-rose-500/10 px-3 py-2 text-xs text-rose-400"
            >
              {error}
            </div>
          )}

          <button
            type="submit"
            disabled={busy}
            className="w-full rounded-md bg-emerald-500 px-4 py-2 text-sm font-semibold text-slate-950 transition-colors hover:bg-emerald-400 disabled:cursor-not-allowed disabled:opacity-60"
          >
            {busy ? "Signing in..." : "Sign in"}
          </button>

          {import.meta.env.DEV && (
            <p className="mt-4 text-center text-[11px] text-slate-400">
              dev accounts: admin / operator / viewer
            </p>
          )}
        </form>
      </div>
    </div>
  );
}
