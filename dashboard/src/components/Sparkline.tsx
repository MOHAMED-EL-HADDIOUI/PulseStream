// Sparkline: minimal recharts AreaChart, no axes/grid/legend.
// Used for the live events/sec series on the Overview page.

import { Area, AreaChart, ResponsiveContainer } from "recharts";

interface SparklineProps {
  data: number[];
  color?: string; // stroke + fill hex
  height?: number;
}

export default function Sparkline({
  data,
  color = "#34d399", // emerald-400
  height = 48,
}: SparklineProps) {
  const points = data.map((value, index) => ({ index, value }));

  return (
    <div style={{ height }} className="w-full">
      {points.length < 2 ? (
        <div className="flex h-full items-center justify-center text-xs text-slate-400">
          awaiting data...
        </div>
      ) : (
        <ResponsiveContainer width="100%" height="100%">
          <AreaChart data={points} margin={{ top: 2, right: 0, bottom: 0, left: 0 }}>
            <defs>
              <linearGradient id={`spark-${color.replace(/[^a-z0-9]/gi, "")}`} x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor={color} stopOpacity={0.35} />
                <stop offset="100%" stopColor={color} stopOpacity={0} />
              </linearGradient>
            </defs>
            <Area
              type="monotone"
              dataKey="value"
              stroke={color}
              strokeWidth={1.5}
              fill={`url(#spark-${color.replace(/[^a-z0-9]/gi, "")})`}
              isAnimationActive={false}
              dot={false}
            />
          </AreaChart>
        </ResponsiveContainer>
      )}
    </div>
  );
}
