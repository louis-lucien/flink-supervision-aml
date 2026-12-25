import { useMemo } from "react";
import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { CHANNEL_LABELS, fmtMinute } from "../format";
import type { KpiRow } from "../types";

const COLORS: Record<string, string> = {
  MOBILE_MONEY: "var(--accent)",
  VIREMENT: "var(--majeure)",
  CARTE: "var(--ok)",
  GUICHET: "var(--muted)",
};

/** Agrégats calculés par Flink (fenêtre TUMBLE d'une minute) et écrits dans PostgreSQL. */
export function KpiMinuteChart({ rows }: { rows: KpiRow[] }) {
  const data = useMemo(() => {
    const byMinute = new Map<string, Record<string, number | string>>();
    for (const r of rows) {
      const entry = byMinute.get(r.debut_minute) ?? { minute: r.debut_minute };
      entry[r.canal] = r.nb_operations;
      byMinute.set(r.debut_minute, entry);
    }
    return [...byMinute.values()];
  }, [rows]);

  return (
    <div className="chart">
      <ResponsiveContainer width="100%" height={220}>
        <BarChart data={data} margin={{ top: 8, right: 12, left: -10, bottom: 0 }}>
          <CartesianGrid stroke="var(--grid)" vertical={false} />
          <XAxis dataKey="minute" tickFormatter={(m: string) => fmtMinute(m)} stroke="var(--muted)" fontSize={11} />
          <YAxis allowDecimals={false} stroke="var(--muted)" fontSize={11} />
          <Tooltip
            labelFormatter={(m) => `Minute de ${fmtMinute(String(m))}`}
            contentStyle={{ background: "var(--panel-2)", border: "1px solid var(--border)", fontSize: 12 }}
          />
          <Legend wrapperStyle={{ fontSize: 12 }} />
          {Object.keys(CHANNEL_LABELS).map((c) => (
            <Bar key={c} dataKey={c} name={CHANNEL_LABELS[c]} stackId="1" fill={COLORS[c]} isAnimationActive={false} />
          ))}
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}
