import { fmtAgo, fmtNumber } from "../format";
import type { ServerStatus } from "../types";

/** Bandeau d'urgence : visible seulement s'il reste des alertes critiques non traitées. */
export function UrgencyBanner({ status }: { status: ServerStatus | null }) {
  const n = status?.stats.open_alerts.CRITIQUE ?? 0;
  if (!status || n === 0) {
    return status ? <div className="urgency calm">✓ Aucune alerte critique en attente</div> : null;
  }
  const oldest = status.stats.oldest_critical;
  const age = oldest ? Date.parse(status.server_time) - Date.parse(oldest) : null;
  return (
    <div className="urgency" role="alert">
      <span className="urgency-icon" aria-hidden>▲</span>
      <strong>{fmtNumber(n)} alerte{n > 1 ? "s" : ""} critique{n > 1 ? "s" : ""} en attente de traitement</strong>
      {age != null && <span> · la plus ancienne attend depuis {fmtAgo(age)}</span>}
      <span className="urgency-hint">Traitez-les dans la file à droite →</span>
    </div>
  );
}
