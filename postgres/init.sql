-- Tables alimentées par les jobs Flink (connecteur JDBC en mode upsert : clé primaire obligatoire)
CREATE USER flink WITH PASSWORD 'flink';

CREATE TABLE alertes (
  alert_id        TEXT PRIMARY KEY,      -- '<règle>:<tx_id>' : déterministe, donc rejouable sans doublon
  regle           TEXT NOT NULL,
  gravite         TEXT NOT NULL,
  compte          TEXT NOT NULL,
  tx_id           TEXT NOT NULL,
  montant         BIGINT NOT NULL,
  heure_evenement TIMESTAMP(3) NOT NULL,  -- UTC
  details         TEXT,
  detectee_le     TIMESTAMP(3) NOT NULL   -- UTC, heure de détection par Flink
);
CREATE INDEX alertes_heure_idx ON alertes (heure_evenement DESC);
CREATE INDEX alertes_compte_idx ON alertes (compte);

CREATE TABLE kpi_minute (
  debut_minute  TIMESTAMP(3) NOT NULL,
  canal         TEXT NOT NULL,
  nb_operations BIGINT NOT NULL,
  volume        BIGINT NOT NULL,
  montant_max   BIGINT NOT NULL,
  PRIMARY KEY (debut_minute, canal)
);

CREATE TABLE rejets (
  src_partition INT NOT NULL,
  src_offset    BIGINT NOT NULL,
  tx_id         TEXT,
  motif         TEXT NOT NULL,
  recu_le       TIMESTAMP(3) NOT NULL,
  PRIMARY KEY (src_partition, src_offset)
);

CREATE TABLE evenements_en_retard (
  tx_id           TEXT PRIMARY KEY,
  heure_evenement TIMESTAMP(3) NOT NULL,
  watermark_alors TIMESTAMP(3) NOT NULL,
  retard_s        BIGINT NOT NULL,
  src_partition   INT NOT NULL,
  src_offset      BIGINT NOT NULL
);

CREATE TABLE doublons (
  tx_id  TEXT PRIMARY KEY,
  copies BIGINT NOT NULL
);

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO flink;

-- Vue de suivi : latence de détection (heure de l'opération → alerte)
CREATE VIEW latence_detection AS
SELECT regle,
       COUNT(*) AS alertes,
       ROUND(PERCENTILE_CONT(0.5)  WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM detectee_le - heure_evenement))::numeric, 2) AS p50_s,
       ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM detectee_le - heure_evenement))::numeric, 2) AS p95_s
FROM alertes
GROUP BY regle;
