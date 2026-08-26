// Top-level error boundary: a render-time throw in any page must degrade to
// a recoverable panel, never a blank screen.

import { Component } from "react";
import type { ErrorInfo, ReactNode } from "react";

interface Props {
  children: ReactNode;
}

interface State {
  error: Error | null;
}

export default class ErrorBoundary extends Component<Props, State> {
  state: State = { error: null };

  static getDerivedStateFromError(error: Error): State {
    return { error };
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    console.error("Unhandled render error:", error, info.componentStack);
  }

  private reset = () => {
    this.setState({ error: null });
  };

  render() {
    const { error } = this.state;
    if (!error) return this.props.children;
    return (
      <div className="flex min-h-screen items-center justify-center bg-slate-950 px-4">
        <div className="w-full max-w-md rounded-lg border border-rose-500/40 bg-slate-900 p-6 text-center">
          <h1 className="mb-2 text-base font-semibold text-slate-100">Something went wrong</h1>
          <p className="mb-4 text-xs text-slate-400">
            The interface hit an unexpected error. Retry, or reload the page.
          </p>
          <pre className="mb-4 max-h-32 overflow-auto rounded-md bg-slate-950 p-3 text-left text-[11px] text-slate-500">
            {error.message}
          </pre>
          <div className="flex justify-center gap-3">
            <button
              type="button"
              onClick={this.reset}
              className="rounded-md bg-emerald-500 px-4 py-2 text-sm font-semibold text-slate-950 hover:bg-emerald-400"
            >
              Try again
            </button>
            <button
              type="button"
              onClick={() => window.location.reload()}
              className="rounded-md border border-slate-700 px-4 py-2 text-sm font-medium text-slate-300 hover:border-slate-500"
            >
              Reload
            </button>
          </div>
        </div>
      </div>
    );
  }
}
