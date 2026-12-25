import { useMemo, useState } from "react";
import { fmtAmount, fmtSeconds, fmtTime, RULE_LABELS, RULE_TECHNIQUE, SEVERITY_ICON, SEVERITY_ORDER } from "../format";
import type { Alert, Severity } from "../types";

type Filter = "OUVERTE" | "ACQUITTEE" | "TOUTES";

interface Props {
  alerts: Map<string, Alert>;
  totalOpen?: Record<Severity, number>;
  operator: string;
  onAcknowledge: (id: string, operator: string, comment: string) => Promise<void>;
}

export function AlertsPanel({ alerts, totalOpen, operator, onAcknowledge }: Props) {
  const [filter, setFilter] = useState<Filter>("OUVERTE");

  const list = useMemo(() => {
    return [...alerts.values()]
      .filter((a) => filter === "TOUTES" || a.statut === filter)
      .sort((a, b) =>
        (a.statut === b.statut ? 0 : a.statut === "OUVERTE" ? -1 : 1) ||
        SEVERITY_ORDER[a.gravite] - SEVERITY_ORDER[b.gravite] ||
        b.detectee_le.localeCompare(a.detectee_le))
      .slice(0, 100);
  }, [alerts, filter]);

  const loadedOpen = useMemo(() => [...alerts.values()].filter((a) => a.statut === "OUVERTE").length, [alerts]);
  const openCount = totalOpen ? totalOpen.CRITIQUE + totalOpen.MAJEURE + totalOpen.MINEURE : loadedOpen;

  return (
    <div className="alerts">
      <div className="alerts-head">
        <div>
          <h2 className="queue-title">File des alertes</h2>
          <div className="muted small">{openCount} ouverte(s) · triées par gravité · 100 premières affichées</div>
        </div>
        <div className="segmented" role="tablist">
          {(["OUVERTE", "ACQUITTEE", "TOUTES"] as Filter[]).map((f) => (
            <button key={f} className={filter === f ? "active" : ""} onClick={() => setFilter(f)}>
              {f === "OUVERTE" ? "Ouvertes" : f === "ACQUITTEE" ? "Acquittées" : "Toutes"}
            </button>
          ))}
        </div>
      </div>
      {!operator.trim() && openCount > 0 && (
        <p className="hint">Saisissez votre nom (champ « Analyste » en haut) pour acquitter une alerte.</p>
      )}
      <ul className="alert-list">
        {list.length === 0 && <li className="empty">Aucune alerte dans cette vue.</li>}
        {list.map((a) => (
          <AlertCard key={a.alert_id} alert={a} operator={operator} onAcknowledge={onAcknowledge} />
        ))}
      </ul>
    </div>
  );
}

function AlertCard({ alert, operator, onAcknowledge }: { alert: Alert } & Omit<Props, "alerts" | "totalOpen">) {
  const [open, setOpen] = useState(false);
  const [comment, setComment] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const sev = alert.gravite.toLowerCase();
  const delay = (Date.parse(alert.detectee_le) - Date.parse(alert.heure_evenement)) / 1000;

  const submit = async () => {
    setBusy(true);
    setError(null);
    try {
      await onAcknowledge(alert.alert_id, operator.trim(), comment.trim());
      setOpen(false);
    } catch (e) {
      setError((e as Error).message);
    } finally {
      setBusy(false);
    }
  };

  return (
    <li className={`alert-card ${sev} ${alert.statut === "ACQUITTEE" ? "acked" : ""}`}>
      <div className="alert-top">
        <span className={`sev ${sev}`}>{SEVERITY_ICON[alert.gravite]} {alert.gravite}</span>
        <span className="rule">{RULE_LABELS[alert.regle] ?? alert.regle}</span>
        <span className="occ" title="Technique Flink SQL de la règle">{RULE_TECHNIQUE[alert.regle] ?? "SQL"}</span>
        <span className="time">{fmtTime(alert.detectee_le)}</span>
      </div>
      <div className="alert-title">{alert.details}</div>
      <div className="alert-meta">
        Compte {alert.compte} · {fmtAmount(alert.montant)} · détectée {delay >= 0 ? `${fmtSeconds(delay)} après l'opération` : "–"}
      </div>

      {alert.statut === "ACQUITTEE" ? (
        <div className="ack-info">
          ✓ Acquittée par {alert.operateur} à {alert.acquittee_le ? fmtTime(alert.acquittee_le) : "–"}
          {alert.commentaire && <> · « {alert.commentaire} »</>}
        </div>
      ) : open ? (
        <div className="ack-form">
          <input
            autoFocus
            value={comment}
            onChange={(e) => setComment(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && !busy && submit()}
            placeholder="Commentaire (facultatif)"
            maxLength={500}
          />
          <button className="primary" onClick={submit} disabled={busy}>Confirmer</button>
          <button onClick={() => setOpen(false)} disabled={busy}>Annuler</button>
          {error && <div className="error">{error}</div>}
        </div>
      ) : (
        <button className="ack-btn" onClick={() => setOpen(true)} disabled={!operator.trim()}>Acquitter</button>
      )}
    </li>
  );
}
