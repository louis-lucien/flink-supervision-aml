-- =====================================================================================
-- Job 2 · Détection AML : 7 règles en Flink SQL, enrichissement Redis, KPI par minute
--   transactions-propres ──► alertes (Kafka, exactement une fois) + alertes / kpi_minute (PostgreSQL)
-- =====================================================================================

SET 'pipeline.name' = 'aml-02-detection';
SET 'table.local-time-zone' = 'UTC';
SET 'parallelism.default' = '3';

SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.min-pause' = '1 s';
SET 'execution.checkpointing.timeout' = '2 min';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
-- État en mémoire (hashmap) : ce job ne retient que quelques minutes d'historique par compte,
-- la mémoire suffit et c'est bien plus rapide que RocksDB (gardé pour le job 1, dont l'état est volumineux).
SET 'state.backend.type' = 'hashmap';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints/detection';
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '2147483647';
SET 'restart-strategy.fixed-delay.delay' = '5 s';
SET 'table.exec.source.idle-timeout' = '10 s';

-- -------------------------------------------------------------------------------------
-- Source : flux propre (dédoublonné), lu uniquement une fois les transactions Kafka validées
-- -------------------------------------------------------------------------------------
CREATE TABLE tx (
  tx_id         STRING,
  event_ms      BIGINT,
  sender        STRING,
  sender_name   STRING,
  receiver      STRING,
  receiver_name STRING,
  receiver_key  STRING,
  amount        BIGINT,
  currency      STRING,
  channel       STRING,
  country_from  STRING,
  country_to    STRING,
  src_partition INT,
  src_offset    BIGINT,
  proc_time AS PROCTIME(),
  event_time AS TO_TIMESTAMP_LTZ(event_ms, 3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'transactions-propres',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'aml-detection',
  'properties.isolation.level' = 'read_committed',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'json'
);

-- -------------------------------------------------------------------------------------
-- Référentiels Redis (modifiables à chaud, pris en compte à l'expiration du cache)
-- -------------------------------------------------------------------------------------
CREATE TABLE pays_risque (
  code    STRING,
  niveau  STRING,
  libelle STRING,
  PRIMARY KEY (code) NOT ENFORCED
) WITH (
  'connector' = 'redis-lookup', 'host' = 'redis', 'key-prefix' = 'pays:',
  'lookup.cache' = 'PARTIAL',
  'lookup.partial-cache.expire-after-write' = '30 s',
  'lookup.partial-cache.cache-missing-key' = 'true',
  'lookup.partial-cache.max-rows' = '1000'
);

CREATE TABLE sanctions (
  nom   STRING,
  liste STRING,
  motif STRING,
  PRIMARY KEY (nom) NOT ENFORCED
) WITH (
  'connector' = 'redis-lookup', 'host' = 'redis', 'key-prefix' = 'sanction:',
  'lookup.cache' = 'PARTIAL',
  'lookup.partial-cache.expire-after-write' = '30 s',
  'lookup.partial-cache.cache-missing-key' = 'true',
  'lookup.partial-cache.max-rows' = '10000'
);

CREATE TABLE comptes (
  compte  STRING,
  kyc     STRING,
  plafond BIGINT,
  PRIMARY KEY (compte) NOT ENFORCED
) WITH (
  'connector' = 'redis-lookup', 'host' = 'redis', 'key-prefix' = 'compte:',
  'lookup.cache' = 'PARTIAL',
  'lookup.partial-cache.expire-after-write' = '5 min',
  'lookup.partial-cache.max-rows' = '100000'
);

-- -------------------------------------------------------------------------------------
-- Sorties
-- -------------------------------------------------------------------------------------
CREATE TABLE alertes_kafka (
  alert_id        STRING,
  regle           STRING,
  gravite         STRING,
  compte          STRING,
  tx_id           STRING,
  montant         BIGINT,
  heure_evenement TIMESTAMP(3),
  details         STRING,
  detectee_le     TIMESTAMP(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'alertes',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'raw',
  'key.fields' = 'compte',
  'value.format' = 'json',
  'value.fields-include' = 'ALL',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = 'aml-detection',
  'properties.transaction.timeout.ms' = '600000'
);

CREATE TABLE alertes_pg (
  alert_id        STRING,
  regle           STRING,
  gravite         STRING,
  compte          STRING,
  tx_id           STRING,
  montant         BIGINT,
  heure_evenement TIMESTAMP(3),
  details         STRING,
  detectee_le     TIMESTAMP(3),
  PRIMARY KEY (alert_id) NOT ENFORCED       -- écriture idempotente : un rejeu n'ajoute rien
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/supervision',
  'table-name' = 'alertes',
  'username' = 'flink', 'password' = 'flink',
  'sink.buffer-flush.interval' = '1 s'
);

CREATE TABLE kpi_minute (
  debut_minute  TIMESTAMP(3),
  canal         STRING,
  nb_operations BIGINT,
  volume        BIGINT,
  montant_max   BIGINT,
  PRIMARY KEY (debut_minute, canal) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/supervision',
  'table-name' = 'kpi_minute',
  'username' = 'flink', 'password' = 'flink',
  'sink.buffer-flush.interval' = '1 s'
);

-- -------------------------------------------------------------------------------------
-- Règles (une vue par règle, même schéma de sortie)
-- -------------------------------------------------------------------------------------

-- R1 · Montant élevé : filtre simple
CREATE TEMPORARY VIEW r1_montant_eleve AS
SELECT CONCAT('MONTANT_ELEVE:', tx_id) AS alert_id,
       CAST('MONTANT_ELEVE' AS STRING) AS regle, CAST('MAJEURE' AS STRING) AS gravite,
       sender AS compte, tx_id, amount AS montant, CAST(event_time AS TIMESTAMP(3)) AS heure_evenement,
       CONCAT('Montant de ', CAST(amount AS STRING), ' XOF (seuil 5 000 000)') AS details
FROM tx
WHERE amount >= 5000000;

-- R2 · Fractionnement (smurfing) : 3 opérations juste sous 1 000 000 XOF en 10 min, même compte.
-- Fenêtre glissante par ligne (OVER), en temps de l'événement : l'alerte tombe dès la 3e opération.
CREATE TEMPORARY VIEW r2_fractionnement AS
SELECT CONCAT('FRACTIONNEMENT:', tx_id) AS alert_id,
       CAST('FRACTIONNEMENT' AS STRING), CAST('CRITIQUE' AS STRING),
       sender, tx_id, amount, CAST(event_time AS TIMESTAMP(3)),
       CONCAT(CAST(n AS STRING), ' opérations entre 900 000 et 999 999 XOF en 10 min, total ', CAST(total AS STRING), ' XOF')
FROM (
  SELECT tx_id, sender, amount, event_time,
         COUNT(*)    OVER w AS n,
         SUM(amount) OVER w AS total
  FROM tx
  WHERE amount BETWEEN 900000 AND 999999
  WINDOW w AS (PARTITION BY sender ORDER BY event_time RANGE BETWEEN INTERVAL '10' MINUTE PRECEDING AND CURRENT ROW)
)
WHERE n = 3;

-- R3 · Rafale : 8 opérations en 30 s sur le même compte
CREATE TEMPORARY VIEW r3_rafale AS
SELECT CONCAT('RAFALE:', tx_id) AS alert_id,
       CAST('RAFALE' AS STRING), CAST('MAJEURE' AS STRING),
       sender, tx_id, amount, CAST(event_time AS TIMESTAMP(3)),
       CONCAT(CAST(n AS STRING), ' opérations en 30 s')
FROM (
  SELECT tx_id, sender, amount, event_time,
         COUNT(*) OVER (PARTITION BY sender ORDER BY event_time
                        RANGE BETWEEN INTERVAL '30' SECOND PRECEDING AND CURRENT ROW) AS n
  FROM tx
)
WHERE n = 8;

-- R4 · Test puis gros montant (séquence, MATCH_RECOGNIZE) : une opération « test » < 1 000 XOF
-- suivie, sur le même compte et en moins de 5 min, d'une opération ≥ 2 000 000 XOF.
-- Optimisation : seules les opérations candidates (petites ou très grosses) entrent dans l'analyse de séquence,
-- soit environ 1 % du flux ; le résultat est identique (on associe la petite opération la plus récente).
CREATE TEMPORARY VIEW tx_candidats_r4 AS
SELECT * FROM tx WHERE amount < 1000 OR amount >= 2000000;

CREATE TEMPORARY VIEW r4_test_puis_gros AS
SELECT CONCAT('TEST_PUIS_GROS:', gros_tx) AS alert_id,
       CAST('TEST_PUIS_GROS' AS STRING), CAST('CRITIQUE' AS STRING),
       sender, gros_tx, gros_montant, CAST(gros_heure AS TIMESTAMP(3)),
       CONCAT('Opération test de ', CAST(test_montant AS STRING), ' XOF puis ', CAST(gros_montant AS STRING),
              ' XOF ', CAST(TIMESTAMPDIFF(SECOND, CAST(test_heure AS TIMESTAMP(3)), CAST(gros_heure AS TIMESTAMP(3))) AS STRING), ' s plus tard')
FROM tx_candidats_r4
MATCH_RECOGNIZE (
  PARTITION BY sender
  ORDER BY event_time
  MEASURES
    A.tx_id      AS test_tx,
    A.amount     AS test_montant,
    A.event_time AS test_heure,
    B.tx_id      AS gros_tx,
    B.amount     AS gros_montant,
    B.event_time AS gros_heure
  ONE ROW PER MATCH
  AFTER MATCH SKIP PAST LAST ROW
  PATTERN (A B) WITHIN INTERVAL '5' MINUTE
  DEFINE
    A AS A.amount < 1000,
    B AS B.amount >= 2000000
);

-- R5 · Pays à risque : référentiel Redis 'pays:<code>'
CREATE TEMPORARY VIEW r5_pays_a_risque AS
SELECT CONCAT('PAYS_A_RISQUE:', t.tx_id) AS alert_id,
       CAST('PAYS_A_RISQUE' AS STRING), CAST('MAJEURE' AS STRING),
       t.sender, t.tx_id, t.amount, CAST(t.event_time AS TIMESTAMP(3)),
       CONCAT('Destination ', t.country_to, ' (', p.libelle, ') classée à risque ', p.niveau)
FROM tx AS t
JOIN pays_risque FOR SYSTEM_TIME AS OF t.proc_time AS p ON t.country_to = p.code
WHERE p.niveau = 'ELEVE';

-- R6 · Liste de sanctions : référentiel Redis 'sanction:<NOM NORMALISÉ>'
CREATE TEMPORARY VIEW r6_sanctions AS
SELECT CONCAT('LISTE_SANCTIONS:', t.tx_id) AS alert_id,
       CAST('LISTE_SANCTIONS' AS STRING), CAST('CRITIQUE' AS STRING),
       t.sender, t.tx_id, t.amount, CAST(t.event_time AS TIMESTAMP(3)),
       CONCAT('Bénéficiaire « ', t.receiver_name, ' » inscrit sur ', s.liste, ' : ', s.motif)
FROM tx AS t
JOIN sanctions FOR SYSTEM_TIME AS OF t.proc_time AS s ON t.receiver_key = s.nom;

-- R7 · Dépassement du plafond KYC : profil client Redis 'compte:<id>'
CREATE TEMPORARY VIEW r7_plafond_kyc AS
SELECT CONCAT('PLAFOND_KYC:', t.tx_id) AS alert_id,
       CAST('PLAFOND_KYC' AS STRING), CAST('MINEURE' AS STRING),
       t.sender, t.tx_id, t.amount, CAST(t.event_time AS TIMESTAMP(3)),
       CONCAT('Montant ', CAST(t.amount AS STRING), ' XOF au-dessus du plafond ', c.kyc, ' (', CAST(c.plafond AS STRING), ' XOF)')
FROM tx AS t
JOIN comptes FOR SYSTEM_TIME AS OF t.proc_time AS c ON t.sender = c.compte
WHERE t.amount > c.plafond;

CREATE TEMPORARY VIEW alertes AS
SELECT *, CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS detectee_le FROM (
  SELECT * FROM r1_montant_eleve
  UNION ALL SELECT * FROM r2_fractionnement
  UNION ALL SELECT * FROM r3_rafale
  UNION ALL SELECT * FROM r4_test_puis_gros
  UNION ALL SELECT * FROM r5_pays_a_risque
  UNION ALL SELECT * FROM r6_sanctions
  UNION ALL SELECT * FROM r7_plafond_kyc
);

EXECUTE STATEMENT SET
BEGIN

  INSERT INTO alertes_kafka SELECT * FROM alertes;
  INSERT INTO alertes_pg    SELECT * FROM alertes;

  -- KPI : fenêtre fixe d'une minute en temps de l'événement (fermée quand le watermark la dépasse)
  INSERT INTO kpi_minute
  SELECT CAST(window_start AS TIMESTAMP(3)), channel, COUNT(*), SUM(amount), MAX(amount)
  FROM TABLE(TUMBLE(TABLE tx, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY window_start, window_end, channel;

END;
