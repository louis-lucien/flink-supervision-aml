export type Severity = "CRITIQUE" | "MAJEURE" | "MINEURE";

/** Opération du flux propre (sortie du job Flink d'ingestion). */
export interface Transaction {
  seq: number;
  tx_id: string;
  ts: string;
  sender: string;
  sender_name: string;
  receiver: string;
  receiver_name: string;
  amount: number;
  channel: string;
  country_from: string;
  country_to: string;
  src_partition: number | null;
  src_offset: number | null;
}

/** Alerte détectée par le job Flink de détection. */
export interface Alert {
  alert_id: string;
  regle: string;
  gravite: Severity;
  compte: string;
  tx_id: string;
  montant: number;
  heure_evenement: string;
  details: string | null;
  detectee_le: string;
  statut: "OUVERTE" | "ACQUITTEE";
  operateur: string | null;
  commentaire: string | null;
  acquittee_le: string | null;
}

export interface JobStatus {
  name: string;
  state: string;
  start_time: number;
  duration_ms: number;
  checkpoint: {
    completed: number;
    failed: number;
    last_id: number | null;
    last_duration_ms: number | null;
    last_size: number | null;
    last_at: number | null;
    restored_id: number | null;
  } | null;
}

export interface ServerStatus {
  server_time: string;
  jobs: JobStatus[] | null;
  lags: Record<string, number | null>;
  stats: {
    open_alerts: Record<Severity, number>;
    open_by_rule: Record<string, number>;
    total_alerts: number;
    oldest_critical: string | null;
    quality: {
      rejets: { motif: string; n: number }[];
      retards: number;
      retard_max_s: number;
      doublons: number;
      copies_ecartees: number;
    };
    latency: { regle: string; n: number; p50: number; p95: number }[];
  };
  feed: { connected: boolean; received: { transactions: number; alertes: number }; last_seq: number };
  ws_clients: number;
  ws_outage_remaining: number;
}

export interface KpiRow {
  debut_minute: string;
  canal: string;
  nb_operations: number;
  volume: number;
  montant_max: number;
}

export type ServerMessage =
  | { type: "transaction"; data: Transaction }
  | { type: "alert"; data: Alert }
  | { type: "status"; data: ServerStatus }
  | { type: "kpi"; data: KpiRow[] }
  | { type: "replay_done"; count: number; gap: boolean; last_seq: number };

export type ConnState = "connexion" | "connecte" | "deconnecte";

export interface Connection {
  state: ConnState;
  attempt: number;
  nextRetryAt: number | null;
}

export interface LogEntry {
  at: number;
  level: "info" | "warn" | "ok";
  text: string;
}

/** Destination des opérations récentes (corridor Sénégal → pays). */
export interface Corridor {
  to: string;
  n: number;
  volume: number;
}

/** Une seconde du graphique, datée par l'heure de l'opération. */
export interface Bucket {
  t: number;
  operations: number;
  alertees: number;
}
