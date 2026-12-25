import { Area, AreaChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { fmtTime } from "../format";
import type { Bucket } from "../types";

/** Opérations du flux propre par seconde (heure de l'opération) et opérations ayant déclenché une alerte Flink. */
export function ThroughputChart({ buckets }: { buckets: Bucket[] }) {
  return (
    <div className="chart">
      <ResponsiveContainer width="100%" height={220}>
        <AreaChart data={buckets} margin={{ top: 8, right: 12, left: -16, bottom: 0 }}>
          <CartesianGrid stroke="var(--grid)" vertical={false} />
          <XAxis dataKey="t" tickFormatter={(t: number) => fmtTime(t * 1000)} minTickGap={60} stroke="var(--muted)" fontSize={11} />
          <YAxis allowDecimals={false} stroke="var(--muted)" fontSize={11} />
          <Tooltip
            labelFormatter={(t) => fmtTime(Number(t) * 1000)}
            contentStyle={{ background: "var(--panel-2)", border: "1px solid var(--border)", fontSize: 12 }}
          />
          <Legend wrapperStyle={{ fontSize: 12 }} />
          <Area type="monotone" dataKey="operations" name="Opérations (flux propre)"
            stroke="var(--accent)" fill="var(--accent)" fillOpacity={0.15} isAnimationActive={false} />
          <Area type="monotone" dataKey="alertees" name="Opérations alertées par Flink"
            stroke="var(--critique)" fill="var(--critique)" fillOpacity={0.6} isAnimationActive={false} />
        </AreaChart>
      </ResponsiveContainer>
    </div>
  );
}
