import { fmtNumber, fmtSeconds, MOTIF_LABELS, RULE_LABELS } from "../format";
import type { ServerStatus } from "../types";

/** Ce que le job d'ingestion a écarté du flux, et le délai de détection mesuré par règle. */
export function QualityPanel({ status }: { status: ServerStatus | null }) {
  const q = status?.stats.quality;
  const latency = status?.stats.latency ?? [];
  const rejets = q?.rejets.reduce((s, r) => s + r.n, 0) ?? 0;
  return (
    <div className="quality">
      <div className="quality-cards">
        <div className="qcard">
          <div className="kpi-label">Messages rejetés</div>
          <div className="kpi-value">{q ? fmtNumber(rejets) : "–"}</div>
          <ul className="mini">
            {q?.rejets.map((r) => <li key={r.motif}>{MOTIF_LABELS[r.motif] ?? r.motif} : {fmtNumber(r.n)}</li>)}
          </ul>
        </div>
        <div className="qcard">
          <div className="kpi-label">Opérations arrivées en retard</div>
          <div className="kpi-value">{q ? fmtNumber(q.retards) : "–"}</div>
          <div className="small muted">tracées, exclues des règles{q && q.retards > 0 && <> · max {fmtNumber(q.retard_max_s)} s</>}</div>
        </div>
        <div className="qcard">
          <div className="kpi-label">Doublons absorbés</div>
          <div className="kpi-value">{q ? fmtNumber(q.copies_ecartees) : "–"}</div>
          <div className="small muted">copies écartées sur {q ? fmtNumber(q.doublons) : "–"} opération(s)</div>
        </div>
      </div>
      <h3>Délai de détection <span className="muted">· heure de l'opération → alerte, 15 dernières minutes</span></h3>
      <table className="compact">
        <thead><tr><th>Règle</th><th className="num">Alertes</th><th className="num">Médiane</th><th className="num">p95</th></tr></thead>
        <tbody>
          {latency.map((l) => (
            <tr key={l.regle}>
              <td>{RULE_LABELS[l.regle] ?? l.regle}</td>
              <td className="num mono">{l.n}</td>
              <td className="num mono">{fmtSeconds(l.p50)}</td>
              <td className="num mono">{fmtSeconds(l.p95)}</td>
            </tr>
          ))}
          {latency.length === 0 && <tr><td colSpan={4} className="empty">Aucune alerte récente.</td></tr>}
        </tbody>
      </table>
    </div>
  );
}
