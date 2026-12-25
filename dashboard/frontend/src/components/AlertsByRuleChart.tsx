import { useMemo } from "react";
import { Bar, BarChart, CartesianGrid, Cell, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { RULE_LABELS, RULE_SEVERITY, SEVERITY_COLOR } from "../format";

/** Comptage fait par le serveur sur toute la table des alertes ; couleur = gravité de la règle. */
export function AlertsByRuleChart({ openByRule }: { openByRule: Record<string, number> | undefined }) {
  const data = useMemo(
    () => Object.keys(RULE_LABELS)
      .map((r) => ({ rule: RULE_LABELS[r], n: openByRule?.[r] ?? 0, color: SEVERITY_COLOR[RULE_SEVERITY[r]] }))
      .sort((a, b) => b.n - a.n),
    [openByRule],
  );

  return (
    <div className="chart">
      <ResponsiveContainer width="100%" height={230}>
        <BarChart data={data} layout="vertical" margin={{ top: 4, right: 16, left: 8, bottom: 0 }}>
          <CartesianGrid stroke="var(--grid)" horizontal={false} />
          <XAxis type="number" allowDecimals={false} stroke="var(--muted)" fontSize={11} />
          <YAxis type="category" dataKey="rule" width={150} stroke="var(--muted)" fontSize={11} interval={0} />
          <Tooltip
            cursor={{ fill: "var(--panel-2)" }}
            contentStyle={{ background: "var(--panel)", border: "1px solid var(--border)", fontSize: 12 }}
            formatter={(v) => [v, "Alertes ouvertes"]}
          />
          <Bar dataKey="n" radius={[0, 6, 6, 0]} isAnimationActive={false} barSize={16}>
            {data.map((d) => <Cell key={d.rule} fill={d.color} />)}
          </Bar>
        </BarChart>
      </ResponsiveContainer>
      <div className="legend-sev">
        <span><i style={{ background: "var(--critique)" }} /> Critique</span>
        <span><i style={{ background: "var(--majeure)" }} /> Majeure</span>
        <span><i style={{ background: "var(--mineure)" }} /> Mineure</span>
      </div>
    </div>
  );
}
