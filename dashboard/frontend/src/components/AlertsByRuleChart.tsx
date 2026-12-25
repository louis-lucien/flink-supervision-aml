import { useMemo } from "react";
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { RULE_LABELS } from "../format";

/** Comptage fait par le serveur sur toute la table des alertes (pas seulement les alertes affichées). */
export function AlertsByRuleChart({ openByRule }: { openByRule: Record<string, number> | undefined }) {
  const data = useMemo(
    () => Object.keys(RULE_LABELS).map((r) => ({ rule: RULE_LABELS[r], n: openByRule?.[r] ?? 0 })),
    [openByRule],
  );

  return (
    <div className="chart">
      <ResponsiveContainer width="100%" height={220}>
        <BarChart data={data} layout="vertical" margin={{ top: 8, right: 16, left: 8, bottom: 0 }}>
          <CartesianGrid stroke="var(--grid)" horizontal={false} />
          <XAxis type="number" allowDecimals={false} stroke="var(--muted)" fontSize={11} />
          <YAxis type="category" dataKey="rule" width={150} stroke="var(--muted)" fontSize={11} interval={0} />
          <Tooltip
            cursor={{ fill: "var(--panel-2)" }}
            contentStyle={{ background: "var(--panel-2)", border: "1px solid var(--border)", fontSize: 12 }}
            formatter={(v) => [v, "Alertes ouvertes"]}
          />
          <Bar dataKey="n" fill="var(--teal)" radius={[0, 4, 4, 0]} isAnimationActive={false} />
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}
