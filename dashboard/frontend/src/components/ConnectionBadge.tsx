import type { Connection } from "../types";

export function ConnectionBadge({ connection }: { connection: Connection }) {
  if (connection.state === "connecte") {
    return <span className="badge ok">● Temps réel connecté</span>;
  }
  if (connection.state === "connexion") {
    return <span className="badge warn">◌ Connexion en cours…</span>;
  }
  const remaining = connection.nextRetryAt
    ? Math.max(0, Math.ceil((connection.nextRetryAt - Date.now()) / 1000))
    : 0;
  return (
    <span className="badge danger">
      ✕ Déconnecté · tentative {connection.attempt} dans {remaining} s
    </span>
  );
}
