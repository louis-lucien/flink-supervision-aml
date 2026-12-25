import { Area, Bar, CartesianGrid, ComposedChart, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { fmtTime } from "../format";
import type { Bucket } from "../types";

/** Opérations du flux propre par seconde (aire, axe de gauche) et opérations alertées par Flink
 *  (barres rouges, axe de droite) : les alertes restent lisibles même quand elles sont rares. */
export function ThroughputChart({ buckets }: { buckets: Bucket[] }) {
  return (
    <div className="chart">
      <ResponsiveContainer width="100%" height={230}>
        <ComposedChart data={buckets} margin={{ top: 8, right: 0, left: -16, bottom: 0 }}>
          <CartesianGrid stroke="var(--grid)" vertical={false} />
          <XAxis dataKey="t" tickFormatter={(t: number) => fmtTime(t * 1000)} minTickGap={60} stroke="var(--muted)" fontSize={11} />
          <YAxis yAxisId="ops" allowDecimals={false} stroke="var(--muted)" fontSize={11} />
          <YAxis yAxisId="alertes" orientation="right" allowDecimals={false} domain={[0, (max: number) => Math.max(3, max)]} stroke="var(--critique)" fontSize={11} width={24} />
          <Tooltip
            labelFormatter={(t) => fmtTime(Number(t) * 1000)}
            contentStyle={{ background: "var(--panel)", border: "1px solid var(--border)", fontSize: 12 }}
          />
          <Legend wrapperStyle={{ fontSize: 12 }} />
          <Area yAxisId="ops" type="monotone" dataKey="operations" name="Opérations / s (flux propre)"
            stroke="var(--accent)" fill="var(--accent)" fillOpacity={0.12} strokeWidth={1.5} isAnimationActive={false} />
          <Bar yAxisId="alertes" dataKey="alertees" name="Opérations alertées par Flink"
            fill="var(--critique)" maxBarSize={5} isAnimationActive={false} />
        </ComposedChart>
      </ResponsiveContainer>
    </div>
  );
}
