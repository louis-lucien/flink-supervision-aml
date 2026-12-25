import { COUNTRIES, fmtCompactAmount, fmtNumber } from "../format";
import type { Corridor } from "../types";

/** Corridors de paiement depuis le Sénégal : où part l'argent, et vers quels pays à risque. */
export function CorridorsPanel({ corridors }: { corridors: Corridor[] }) {
  const max = Math.max(1, ...corridors.map((c) => c.n));
  const total = corridors.reduce((s, c) => s + c.n, 0);
  return (
    <div className="corridors">
      {corridors.length === 0 && <p className="empty">En attente des premières opérations…</p>}
      {corridors.map((c) => {
        const info = COUNTRIES[c.to];
        const risk = info?.risk;
        return (
          <div key={c.to} className={`corridor ${risk ? `risk-${risk.toLowerCase()}` : ""}`}>
            <div className="corridor-label">
              <span className="mono code">SN → {c.to}</span>
              <span>{info?.name ?? c.to}</span>
              {risk && <span className={`risk-tag ${risk.toLowerCase()}`}>{risk === "ELEVE" ? "risque élevé" : "vigilance"}</span>}
            </div>
            <div className="corridor-bar"><span style={{ width: `${(c.n / max) * 100}%` }} /></div>
            <div className="corridor-figures mono">
              {fmtNumber(c.n)} op. · {total ? Math.round((c.n / total) * 100) : 0} % · {fmtCompactAmount(c.volume)}
            </div>
          </div>
        );
      })}
      <p className="note">Sur les {fmtNumber(total)} dernières opérations du flux propre. Niveaux de risque : référentiel Redis utilisé par la règle « Pays à risque ».</p>
    </div>
  );
}
