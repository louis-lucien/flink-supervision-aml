-- =====================================================================================
-- Job 1 · Ingestion : contrôle qualité, événements en retard, dédoublonnage
--   transactions (brut, au moins une fois) ──► transactions-propres (exactement une fois)
--   + tables de suivi PostgreSQL : rejets, evenements_en_retard, doublons
-- =====================================================================================

SET 'pipeline.name' = 'aml-01-ingestion';
SET 'table.local-time-zone' = 'UTC';
-- Parallélisme = nombre de partitions du topic
SET 'parallelism.default' = '3';

-- Checkpoints : état et offsets Kafka sauvegardés ensemble toutes les 5 s
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.min-pause' = '1 s';
SET 'execution.checkpointing.timeout' = '2 min';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'state.backend.type' = 'rocksdb';
SET 'state.backend.incremental' = 'true';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints/ingestion';
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '2147483647';
SET 'restart-strategy.fixed-delay.delay' = '5 s';

-- Le dédoublonnage garde 1 h d'identifiants en mémoire (au-delà, un doublon n'est plus reconnu)
SET 'table.exec.state.ttl' = '1 h';
-- Une partition sans trafic ne bloque pas le watermark plus de 10 s
SET 'table.exec.source.idle-timeout' = '10 s';

-- -------------------------------------------------------------------------------------
-- Source : flux brut publié par les systèmes amont (des doublons et retards sont possibles)
-- -------------------------------------------------------------------------------------
CREATE TABLE transactions_brutes (
  tx_id           STRING,
  event_ms        BIGINT,                 -- heure de l'opération chez l'émetteur (epoch ms)
  sender          STRING,
  sender_name     STRING,
  receiver        STRING,
  receiver_name   STRING,
  amount          BIGINT,
  currency        STRING,
  channel         STRING,
  country_from    STRING,
  country_to      STRING,
  kafka_partition INT    METADATA FROM 'partition' VIRTUAL,
  kafka_offset    BIGINT METADATA FROM 'offset'    VIRTUAL,
  proc_time AS PROCTIME(),
  event_time AS TO_TIMESTAMP_LTZ(COALESCE(event_ms, 0), 3),
  -- Désordre toléré : 5 s. Au-delà, l'événement est « en retard ».
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'transactions',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'aml-ingestion',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'json',
  'json.fail-on-missing-field' = 'false',
  'json.ignore-parse-errors' = 'true'
);

-- -------------------------------------------------------------------------------------
-- Sorties
-- -------------------------------------------------------------------------------------
CREATE TABLE transactions_propres (
  tx_id           STRING,
  event_ms        BIGINT,
  sender          STRING,
  sender_name     STRING,
  receiver        STRING,
  receiver_name   STRING,
  receiver_key    STRING,                 -- nom normalisé, clé de la liste de sanctions
  amount          BIGINT,
  currency        STRING,
  channel         STRING,
  country_from    STRING,
  country_to      STRING,
  src_partition   INT,                    -- traçabilité : position d'origine dans le flux brut
  src_offset      BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'transactions-propres',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'raw',
  'key.fields' = 'sender',                -- même compte = même partition = ordre conservé
  'value.format' = 'json',
  'value.fields-include' = 'ALL',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = 'aml-ingestion',
  'properties.transaction.timeout.ms' = '600000'
);

CREATE TABLE rejets (
  src_partition INT,
  src_offset    BIGINT,
  tx_id         STRING,
  motif         STRING,
  recu_le       TIMESTAMP(3),
  PRIMARY KEY (src_partition, src_offset) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/supervision',
  'table-name' = 'rejets',
  'username' = 'flink', 'password' = 'flink',
  'sink.buffer-flush.interval' = '1 s'
);

CREATE TABLE evenements_en_retard (
  tx_id          STRING,
  heure_evenement TIMESTAMP(3),
  watermark_alors TIMESTAMP(3),
  retard_s       BIGINT,
  src_partition  INT,
  src_offset     BIGINT,
  PRIMARY KEY (tx_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/supervision',
  'table-name' = 'evenements_en_retard',
  'username' = 'flink', 'password' = 'flink',
  'sink.buffer-flush.interval' = '1 s'
);

CREATE TABLE doublons (
  tx_id   STRING,
  copies  BIGINT,
  PRIMARY KEY (tx_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/supervision',
  'table-name' = 'doublons',
  'username' = 'flink', 'password' = 'flink',
  'sink.buffer-flush.interval' = '1 s'
);

-- -------------------------------------------------------------------------------------
-- Logique
-- -------------------------------------------------------------------------------------
CREATE TEMPORARY VIEW controle AS
SELECT *,
  CASE
    WHEN tx_id IS NULL OR tx_id = ''          THEN 'IDENTIFIANT_ABSENT'
    WHEN event_ms IS NULL                     THEN 'HEURE_ABSENTE'
    WHEN amount IS NULL                       THEN 'MONTANT_ABSENT'
    WHEN amount <= 0                          THEN 'MONTANT_NEGATIF_OU_NUL'
    WHEN sender IS NULL OR receiver IS NULL   THEN 'COMPTE_ABSENT'
    WHEN currency IS NULL OR currency <> 'XOF' THEN 'DEVISE_INATTENDUE'
    ELSE NULL
  END AS motif_rejet
FROM transactions_brutes;

CREATE TEMPORARY VIEW valides_a_l_heure AS
SELECT * FROM controle
WHERE motif_rejet IS NULL
  AND (CURRENT_WATERMARK(event_time) IS NULL OR event_time >= CURRENT_WATERMARK(event_time));

-- Dédoublonnage « garder la première copie » : sortie en ajout seul, compatible avec Kafka
CREATE TEMPORARY VIEW dedoublonnees AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY tx_id ORDER BY proc_time ASC) AS rn
  FROM valides_a_l_heure
) WHERE rn = 1;

EXECUTE STATEMENT SET
BEGIN

  INSERT INTO transactions_propres
  SELECT tx_id, event_ms, sender, sender_name, receiver, receiver_name,
         UPPER(TRIM(REGEXP_REPLACE(receiver_name, '\s+', ' '))) AS receiver_key,
         amount, currency, channel, country_from, country_to,
         kafka_partition, kafka_offset
  FROM dedoublonnees;

  INSERT INTO rejets
  SELECT kafka_partition, kafka_offset, tx_id, motif_rejet, CAST(proc_time AS TIMESTAMP(3))
  FROM controle
  WHERE motif_rejet IS NOT NULL;

  INSERT INTO evenements_en_retard
  SELECT tx_id,
         CAST(event_time AS TIMESTAMP(3)),
         CAST(CURRENT_WATERMARK(event_time) AS TIMESTAMP(3)),
         TIMESTAMPDIFF(SECOND, CAST(event_time AS TIMESTAMP(3)), CAST(CURRENT_WATERMARK(event_time) AS TIMESTAMP(3))),
         kafka_partition, kafka_offset
  FROM controle
  WHERE motif_rejet IS NULL
    AND CURRENT_WATERMARK(event_time) IS NOT NULL
    AND event_time < CURRENT_WATERMARK(event_time);

  INSERT INTO doublons
  SELECT tx_id, COUNT(*) AS copies
  FROM controle
  WHERE motif_rejet IS NULL
  GROUP BY tx_id
  HAVING COUNT(*) > 1;

END;
