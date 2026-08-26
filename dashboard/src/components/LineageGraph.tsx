// Lineage graph: dependency-free horizontal layered SVG flow.
// Renders the recursive upstream graph from GET /v1/lineage/trace with the
// traced node at the far right, upstream ancestors layered to the left.
//
// Layout algorithm (all local, no graph libs):
//   1. Prune edges to the upstream closure of the traced node.
//   2. Longest-path layering (Kahn topological order; cycle-safe).
//   3. Fixed-size columns/rows; edges drawn as cubic beziers with arrows.

import { useMemo } from "react";

import type { LineageGraph } from "../types";

// --- layout constants (px) ---
const NODE_W = 190;
const NODE_H = 34;
const COL_GAP = 90; // room for edge labels
const ROW_H = 52;
const PAD = 24;

// Node accent by URI scheme (see lineage node URI scheme, DATA_CONTRACTS sec 4).
interface NodeStyle {
  stroke: string;
  fill: string;
  prefixColor: string;
}

function styleFor(id: string): NodeStyle {
  if (id.startsWith("kafka:")) return { stroke: "#0ea5e9", fill: "rgba(14,165,233,0.10)", prefixColor: "#38bdf8" };
  if (id.startsWith("iceberg:")) return { stroke: "#8b5cf6", fill: "rgba(139,92,246,0.10)", prefixColor: "#a78bfa" };
  if (id.startsWith("postgres:")) return { stroke: "#10b981", fill: "rgba(16,185,129,0.10)", prefixColor: "#34d399" };
  if (id.startsWith("dbt:")) return { stroke: "#f59e0b", fill: "rgba(245,158,11,0.10)", prefixColor: "#fbbf24" };
  if (id.startsWith("service:")) return { stroke: "#64748b", fill: "rgba(100,116,139,0.12)", prefixColor: "#94a3b8" };
  if (id.startsWith("clickhouse:")) return { stroke: "#f43f5e", fill: "rgba(244,63,94,0.08)", prefixColor: "#fb7185" };
  return { stroke: "#64748b", fill: "rgba(100,116,139,0.10)", prefixColor: "#94a3b8" };
}

function truncate(s: string, max = 26): string {
  return s.length > max ? `${s.slice(0, max - 2)}..` : s;
}

interface Positioned {
  id: string;
  x: number;
  y: number;
}

interface PositionedEdge {
  from: Positioned;
  to: Positioned;
  job: string;
  kind: string;
}

function computeLayout(node: string, edges: LineageGraph["edges"]) {
  // 1. Upstream closure of the traced node.
  const byDownstream = new Map<string, Array<{ upstream: string; job: string; kind: string }>>();
  for (const e of edges) {
    const list = byDownstream.get(e.downstream) ?? [];
    list.push({ upstream: e.upstream, job: e.job, kind: e.kind });
    byDownstream.set(e.downstream, list);
  }

  const closure = new Set<string>([node]);
  const queue: string[] = [node];
  while (queue.length > 0) {
    const current = queue.pop() as string;
    for (const e of byDownstream.get(current) ?? []) {
      if (!closure.has(e.upstream)) {
        closure.add(e.upstream);
        queue.push(e.upstream);
      }
    }
  }

  // Prune edges to the closure.
  const inner = edges.filter((e) => closure.has(e.upstream) && closure.has(e.downstream));

  // 2. Kahn topological order + longest-path layering.
  const inDegree = new Map<string, number>();
  const out = new Map<string, string[]>();
  for (const id of closure) {
    inDegree.set(id, 0);
    out.set(id, []);
  }
  for (const e of inner) {
    inDegree.set(e.downstream, (inDegree.get(e.downstream) ?? 0) + 1);
    (out.get(e.upstream) as string[]).push(e.downstream);
  }

  const layer = new Map<string, number>();
  const ready: string[] = [];
  for (const [id, deg] of inDegree) {
    if (deg === 0) {
      ready.push(id);
      layer.set(id, 0);
    }
  }
  let guard = 0;
  while (ready.length > 0 && guard < closure.size * 4 + 16) {
    guard += 1;
    const id = ready.shift() as string;
    const base = layer.get(id) ?? 0;
    for (const next of out.get(id) ?? []) {
      const proposed = base + 1;
      if (proposed > (layer.get(next) ?? 0)) layer.set(next, proposed);
      const deg = (inDegree.get(next) ?? 1) - 1;
      inDegree.set(next, deg);
      if (deg === 0) ready.push(next);
    }
  }
  // Cycle safety: anything left unlayered sits at layer 0.
  for (const id of closure) {
    if (!layer.has(id)) layer.set(id, 0);
  }

  // 3. Position: columns by layer, rows stacked + vertically centered.
  const columns = new Map<number, string[]>();
  let maxLayer = 0;
  for (const [id, l] of layer) {
    maxLayer = Math.max(maxLayer, l);
    const list = columns.get(l) ?? [];
    list.push(id);
    columns.set(l, list);
  }
  for (const list of columns.values()) list.sort();

  let maxRows = 1;
  for (const list of columns.values()) maxRows = Math.max(maxRows, list.length);

  const positions = new Map<string, Positioned>();
  for (const [l, list] of columns) {
    const offsetY = ((maxRows - list.length) * ROW_H) / 2;
    list.forEach((id, index) => {
      positions.set(id, {
        id,
        x: PAD + l * (NODE_W + COL_GAP),
        y: PAD + offsetY + index * ROW_H,
      });
    });
  }

  const positionedEdges: PositionedEdge[] = [];
  for (const e of inner) {
    const from = positions.get(e.upstream);
    const to = positions.get(e.downstream);
    if (from && to) positionedEdges.push({ from, to, job: e.job, kind: e.kind });
  }

  const width = PAD * 2 + (maxLayer + 1) * NODE_W + maxLayer * COL_GAP;
  const height = PAD * 2 + maxRows * ROW_H;

  return { positions, positionedEdges, width, height };
}

interface LineageGraphViewProps {
  graph: LineageGraph;
}

export default function LineageGraphView({ graph }: LineageGraphViewProps) {
  const layout = useMemo(
    () => computeLayout(graph.node, graph.edges),
    [graph.node, graph.edges],
  );

  return (
    <div className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-900 p-4">
      <svg
        width={layout.width}
        height={layout.height}
        viewBox={`0 0 ${layout.width} ${layout.height}`}
        role="img"
        aria-label={`Lineage trace for ${graph.node}`}
        className="min-w-full"
      >
        <defs>
          <marker
            id="lineage-arrow"
            viewBox="0 0 8 8"
            refX="7"
            refY="4"
            markerWidth="7"
            markerHeight="7"
            orient="auto-start-reverse"
          >
            <path d="M0 0 L8 4 L0 8 z" fill="#64748b" />
          </marker>
        </defs>

        {/* Edges */}
        {layout.positionedEdges.map((e, index) => {
          const x1 = e.from.x + NODE_W;
          const y1 = e.from.y + NODE_H / 2;
          const x2 = e.to.x;
          const y2 = e.to.y + NODE_H / 2;
          const dx = Math.max(30, (x2 - x1) / 2);
          const path = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;
          const midX = (x1 + x2) / 2;
          const midY = (y1 + y2) / 2;
          const highlighted = e.to.id === graph.node || e.from.id === graph.node;
          return (
            <g key={`edge-${index}`}>
              <title>{`${e.from.id} -> ${e.to.id} (${e.kind}, job: ${e.job})`}</title>
              <path
                d={path}
                fill="none"
                stroke={highlighted ? "#7dd3fc" : "#475569"}
                strokeWidth={highlighted ? 1.6 : 1.2}
                markerEnd="url(#lineage-arrow)"
              />
              <text
                x={midX}
                y={midY - 5}
                textAnchor="middle"
                fontSize={9}
                fontFamily="ui-monospace, monospace"
                fill="#64748b"
              >
                {truncate(e.job, 18)}
              </text>
            </g>
          );
        })}

        {/* Nodes */}
        {[...layout.positions.values()].map((pos) => {
          const isTarget = pos.id === graph.node;
          const style = styleFor(pos.id);
          const colon = pos.id.indexOf(":");
          const prefix = colon >= 0 ? pos.id.slice(0, colon) : "node";
          const name = colon >= 0 ? pos.id.slice(colon + 1) : pos.id;
          return (
            <g key={pos.id}>
              <title>{pos.id}</title>
              <rect
                x={pos.x}
                y={pos.y}
                width={NODE_W}
                height={NODE_H}
                rx={6}
                fill={style.fill}
                stroke={isTarget ? "#e2e8f0" : style.stroke}
                strokeWidth={isTarget ? 2 : 1.2}
              />
              <text
                x={pos.x + 10}
                y={pos.y + 13}
                fontSize={8}
                fontFamily="ui-monospace, monospace"
                fill={style.prefixColor}
                letterSpacing={1}
              >
                {prefix.toUpperCase()}
              </text>
              <text
                x={pos.x + 10}
                y={pos.y + 26}
                fontSize={10.5}
                fontFamily="ui-monospace, monospace"
                fill={isTarget ? "#f1f5f9" : "#cbd5e1"}
              >
                {truncate(name, 26)}
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}
