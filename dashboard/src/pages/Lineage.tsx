// Lineage page: trace the upstream lineage of a node
// (default dbt:gold.daily_revenue) via GET /v1/lineage/trace and render the
// recursive upstream graph as a layered flow.

import { useCallback, useEffect, useState } from "react";

import ErrorBanner from "../components/ErrorBanner";
import LineageGraphView from "../components/LineageGraph";
import { fetchLineageTrace } from "../api";
import { messageOf } from "../lib/format";
import type { LineageGraph } from "../types";

const DEFAULT_NODE = "dbt:gold.daily_revenue";

import { monoInputClass as inputClass } from "../lib/ui";

export default function LineagePage() {
  const [input, setInput] = useState(DEFAULT_NODE);
  const [node, setNode] = useState(DEFAULT_NODE);
  const [graph, setGraph] = useState<LineageGraph | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const load = useCallback(async (target: string) => {
    setLoading(true);
    setError(null);
    try {
      const data = await fetchLineageTrace(target);
      setGraph(data);
    } catch (err) {
      setError(messageOf(err));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load(node);
  }, [node, load]);

  function onSubmit(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const target = input.trim();
    if (target) setNode(target);
  }

  return (
    <div className="space-y-6">
      {/* Node selector */}
      <section className="rounded-lg border border-slate-800 bg-slate-900 p-4">
        <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
          Trace upstream lineage
        </h2>
        <p className="mt-1 text-sm text-slate-500">
          Recursive upstream graph from Postgres lineage_edges. Node URIs:
          kafka:&lt;topic&gt;, iceberg:&lt;schema.table&gt;, dbt:&lt;model&gt;,
          postgres:&lt;table&gt;, clickhouse:&lt;db.table&gt;, api:&lt;path&gt;.
        </p>
        <form onSubmit={onSubmit} className="mt-3 flex flex-col gap-2 sm:flex-row sm:items-center">
          <input
            type="text"
            value={input}
            onChange={(e) => setInput(e.target.value)}
            placeholder={DEFAULT_NODE}
            aria-label="Lineage node URI"
            className={`${inputClass} sm:max-w-md`}
          />
          <button
            type="submit"
            className="rounded-md bg-sky-500 px-4 py-2 text-sm font-semibold text-slate-950 transition-colors hover:bg-sky-400"
          >
            Trace
          </button>
          {loading && <span className="animate-pulse text-xs text-slate-500">tracing...</span>}
        </form>
      </section>

      {/* Result */}
      {error && (
        <ErrorBanner
          tone="danger"
          message={`Failed to load lineage for ${node}: ${error}`}
          onRetry={() => void load(node)}
        />
      )}

      {!error && graph && (
        <section>
          <div className="mb-3 flex items-center justify-between">
            <span className="font-mono text-xs text-slate-400">
              {graph.node} | {graph.edges.length} edges
            </span>
            <span className="text-[10px] uppercase tracking-widest text-slate-400">
              flow: upstream → traced node
            </span>
          </div>
          <LineageGraphView graph={graph} />
        </section>
      )}
    </div>
  );
}
