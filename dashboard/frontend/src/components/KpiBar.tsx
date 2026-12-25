import { fmtNumber, SEVERITY_ICON } from "../format";
import type { Bucket, ServerStatus } from "../types";

export function KpiBar({ status, buckets }: { status: ServerStatus | null; buckets: Bucket[] }) {
  const s = status?.stats;
  // Débit : moyenne sur les 30 dernières secondes complètes (les 5 dernières sont encore incomplètes,
  // le flux propre n'étant publié qu'aux checkpoints).
  const recent = buckets.slice(-35, -5);
  const rate = recent.length ? recent.reduce((n, b) => n + b.operations, 0) / recent.length : null;
  const jobs = status?.jobs;
  const running = jobs ? jobs.filter((j) => j.state === "RUNNING").length : null;
  return (
    <div className="kpis">
      <Kpi label="Jobs Flink en cours" value={running == null ? "–" : `${running} / ${jobs!.length}`}
        tone={running != null && running < (jobs?.length ?? 0) ? "critique" : undefined} />
      <Kpi label="Opérations / s" value={rate == null ? "–" : rate.toLocaleString("fr-FR", { maximumFractionDigits: 1 })} />
      <Kpi label={`${SEVERITY_ICON.CRITIQUE} Alertes critiques ouvertes`} value={s ? fmtNumber(s.open_alerts.CRITIQUE) : "–"}
        tone={s && s.open_alerts.CRITIQUE > 0 ? "critique" : undefined} />
      <Kpi label={`${SEVERITY_ICON.MAJEURE} Alertes majeures ouvertes`} value={s ? fmtNumber(s.open_alerts.MAJEURE) : "–"}
        tone={s && s.open_alerts.MAJEURE > 0 ? "majeure" : undefined} />
      <Kpi label={`${SEVERITY_ICON.MINEURE} Alertes mineures ouvertes`} value={s ? fmtNumber(s.open_alerts.MINEURE) : "–"} />
      <Kpi label="Alertes détectées (total)" value={s ? fmtNumber(s.total_alerts) : "–"} />
    </div>
  );
}

function Kpi({ label, value, tone }: { label: string; value: string; tone?: "critique" | "majeure" }) {
  return (
    <div className={`kpi ${tone ?? ""}`}>
      <div className="kpi-label">{label}</div>
      <div className="kpi-value">{value}</div>
    </div>
  );
}
