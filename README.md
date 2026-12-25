# flink-supervision — Détection AML/CFT en temps réel avec Flink SQL

Ce pipeline de streaming surveille des opérations de transfert d'argent (mobile money, virements, retraits)
et lève des alertes anti-blanchiment (AML/CFT) quelques secondes après chaque opération.
Le traitement repose sur **Apache Flink SQL**, avec Kafka, Redis et PostgreSQL autour.

> J'ai mis Flink en œuvre sur ce projet personnel, pendant ma montée en compétence.
> Les données sont simulées : comptes, noms et listes de sanctions sont fictifs.

---

## Architecture

```
 producer (Python)          JOB 1 « aml-01-ingestion »               JOB 2 « aml-02-detection »
 ───────────────            ─────────────────────────                ──────────────────────────
 opérations + défauts  ──►  Kafka « transactions »  ──►  contrôle qualité   Kafka « transactions-propres »
 (désordre, retards,         (brut, 3 partitions)        retards (watermark)  ──►  7 règles AML
  doublons, invalides)                                   dédoublonnage            + enrichissement Redis
                                                         normalisation            + KPI par minute
                                  │                          │                          │
                                  ▼                          ▼                          ▼
                       PostgreSQL : rejets,         Kafka « transactions-propres »   Kafka « alertes »
                       evenements_en_retard,        (exactly-once)                   PostgreSQL : alertes,
                       doublons                                                      kpi_minute
```

- **Job 1 (ingestion)** nettoie le flux brut :
  - rejette les messages invalides, avec leur motif ;
  - trace les opérations arrivées trop tard ;
  - élimine les doublons ;
  - normalise les noms.
- **Job 2 (détection)** applique les règles métier au flux propre.

Le flux est découpé en deux jobs, comme une architecture *bronze → propre*. Le flux propre se rejoue et se réutilise, et chaque job redémarre sans toucher l'autre.

| Composant | Rôle |
|---|---|
| Flink 1.20 (1 JobManager, 1 TaskManager, 6 slots) | Moteur de traitement, jobs en Flink SQL |
| Kafka 3.8 (KRaft) | Topics `transactions`, `transactions-propres`, `alertes` |
| Redis 7 | Référentiels interrogés à la volée : pays à risque, sanctions, profils KYC |
| PostgreSQL 16 | Alertes, KPI, rejets, retards, doublons, vue de latence |
| Connecteur Java `redis-lookup` | Connecteur Flink écrit pour ce projet (voir plus bas) |
| Tableau de bord FastAPI + React | Affiche ce que Flink produit : alertes, état des jobs, qualité du flux (voir plus bas) |

---

## Les 7 règles de détection

| Règle | Technique Flink SQL | Gravité |
|---|---|---|
| R1 `MONTANT_ELEVE` : opération ≥ 5 000 000 XOF | filtre simple | MAJEURE |
| R2 `FRACTIONNEMENT` : 3 opérations entre 900 000 et 999 999 XOF en 10 min (montants juste sous le seuil) | fenêtre `OVER … RANGE INTERVAL '10' MINUTE` | CRITIQUE |
| R3 `RAFALE` : 8 opérations du même compte en 30 s | fenêtre `OVER … RANGE INTERVAL '30' SECOND` | MAJEURE |
| R4 `TEST_PUIS_GROS` : petite opération test (< 1 000) suivie en moins de 5 min d'une opération ≥ 2 000 000 | `MATCH_RECOGNIZE` (reconnaissance de séquence) | CRITIQUE |
| R5 `PAYS_A_RISQUE` : destination classée « ELEVE » | jointure de référence (*lookup join*) sur Redis | MAJEURE |
| R6 `LISTE_SANCTIONS` : bénéficiaire sur une liste de sanctions, nom normalisé (casse et espaces) | lookup join sur Redis | CRITIQUE |
| R7 `PLAFOND_KYC` : montant au-dessus du plafond du niveau KYC du compte | lookup join sur Redis | MINEURE |

Chaque alerte porte un identifiant déterministe `<REGLE>:<tx_id>`. Ce point compte pour l'exactly-once : voir plus bas.
Une fenêtre `TUMBLE` d'une minute calcule aussi des KPI par canal : nombre d'opérations, volume, montant maximal.

---

## Les points techniques

### Temps d'événement, watermark et retards
- Les calculs utilisent l'heure de l'opération (`event_time`), pas l'heure d'arrivée.
- Le watermark tolère **5 s de désordre**.
- Une opération plus vieille que le watermark (`CURRENT_WATERMARK`) est écartée des règles. Elle est quand même **tracée** dans `evenements_en_retard`, avec son retard en secondes : rien n'est perdu sans trace.
- Un délai d'inactivité de 10 s empêche une partition vide de bloquer le watermark.

### Dédoublonnage
`ROW_NUMBER() OVER (PARTITION BY tx_id ORDER BY proc_time) = 1` garde la première copie.
Le résultat reste en mode *append* : le topic aval ne reçoit jamais de rétractation.
L'état est purgé après 1 h (`table.exec.state.ttl`), et les copies sont comptées dans `doublons`.

### Exactly-once de bout en bout
- **Checkpoints** toutes les 5 s en mode `EXACTLY_ONCE`, conservés après un arrêt.
- **Sinks Kafka transactionnels** (`sink.delivery-guarantee = exactly-once`). Les messages sont validés au checkpoint, et les consommateurs lisent en `read_committed`.
- **Sinks PostgreSQL idempotents** : un upsert sur une clé déterministe (`alert_id`) ne crée pas de doublon quand Flink rejoue après une panne.

### Connecteur Redis écrit en Java (`connector-redis/`)
Flink n'a pas de connecteur Redis officiel pour les jointures de référence. J'en ai écrit un avec l'API officielle des connecteurs :
- `DynamicTableSourceFactory` et `LookupTableSource` ;
- `LookupFunction`, qui lit un hash Redis par clé ;
- un cache partiel `PartialCachingLookupProvider`, avec expiration et mise en cache des clés absentes ;
- des nouvelles tentatives avec attente croissante ;
- des métriques Flink `redisLookups`, `redisMisses` et `redisErrors`.

Jedis est relocalisé dans le jar (shade) pour éviter les conflits de dépendances. Le connecteur a des tests unitaires (JUnit 5).

```sql
CREATE TABLE comptes (compte STRING, kyc STRING, plafond BIGINT, PRIMARY KEY (compte) NOT ENFORCED)
WITH ('connector' = 'redis-lookup', 'host' = 'redis', 'key-prefix' = 'compte:',
      'lookup.cache' = 'PARTIAL', 'lookup.partial-cache.expire-after-write' = '5 min');
```

### Choix d'état
- Le job 1 utilise **RocksDB** avec checkpoints incrémentaux. Son état de dédoublonnage (1 h de `tx_id`) peut devenir gros.
- Le job 2 garde son état **en mémoire** (`hashmap`). Il ne retient que quelques minutes d'historique par compte, et ce choix l'a rendu beaucoup plus rapide (voir les performances).

---

## Tableau de bord (FastAPI + React)

![Tableau de bord](docs/tableau-de-bord.png)

Le tableau de bord **ne contient aucune règle métier** : toute la détection est faite par Flink. Il se contente d'afficher ce que Flink produit.

- **Backend FastAPI** (`dashboard/backend`) :
  - écoute les topics `alertes` et `transactions-propres` en `read_committed`, sans groupe de consommateurs, donc sans gêner les jobs ;
  - lit les tables PostgreSQL écrites par Flink : alertes, KPI, rejets, retards, doublons ;
  - interroge l'API REST de Flink : état des jobs, checkpoints, reprise après panne ;
  - mesure le retard Kafka de chaque job ;
  - diffuse le tout en WebSocket.
- **Frontend React** (`dashboard/frontend`), pensé pour le travail d'un analyste conformité :
  - un **bandeau d'urgence** quand des alertes critiques attendent, avec l'ancienneté de la plus vieille ;
  - le **pipeline en direct** (topic → job 1 → topic → job 2 → alertes), qui sert aussi de rangée d'indicateurs : état de chaque étape, chiffre clé, flux animé ;
  - la **file des alertes**, fixée à droite et triée par gravité. Chaque alerte affiche la technique Flink de sa règle (fenêtre OVER, MATCH_RECOGNIZE, lookup Redis), son délai de détection et un bouton d'acquittement ;
  - les graphiques du flux, et les alertes ouvertes par règle, colorées selon la gravité ;
  - les **corridors de paiement** depuis le Sénégal, avec les pays sous vigilance ou à risque élevé ;
  - les KPI par minute calculés par Flink, l'état des jobs, la qualité du flux et le délai de détection par règle.
- **Acquittement** : il est rangé dans une table à part (`traitement_alertes`). Si Flink rejoue une alerte après une panne, l'acquittement n'est pas écrasé.
- **Coupure réseau** : un bouton coupe la connexion temps réel pendant 15 s. À la reconnexion, le navigateur récupère les opérations manquées (numéro de séquence) et recharge les alertes.

---

## Lancer le projet

Prérequis : Docker Desktop, avec environ 4 Go de RAM disponibles.

```bash
docker compose up -d --build
```

- **Tableau de bord : http://localhost:8090** (API et documentation OpenAPI : http://localhost:8002/docs).
- Interface Flink : http://localhost:8081. Les deux jobs doivent être en `RUNNING`.
- Les jobs sont soumis automatiquement par le service `sql-submit`, qui ne soumet jamais deux fois le même job.
- Le simulateur envoie 8 opérations/s. Il injecte des défauts de flux et un scénario suspect toutes les 12 s.

Pour consulter les alertes :

```bash
docker compose exec postgres psql -U postgres -d supervision \
  -c "SELECT regle, gravite, compte, montant, detectee_le FROM alertes ORDER BY detectee_le DESC LIMIT 10;"
docker compose exec postgres psql -U postgres -d supervision -c "SELECT * FROM latence_detection;"
```

Ports exposés : tableau de bord 8090, API 8002, Flink 8081, Kafka 39092, Redis 6380, PostgreSQL 5434.

---

## Tests et résultats mesurés

Tous les tests tournent dans un conteneur (`--profile test`). Ils utilisent des comptes de test uniques et ne gênent donc pas le flux en cours.

| Test | Commande | Ce qui est vérifié | Résultat |
|---|---|---|---|
| Bout en bout | `docker compose --profile test run --rm tests python e2e_check.py` | 21 messages piégés (désordre, doublon, retard de 120 s, message invalide, nom de sanction mal saisi…) : les 7 alertes attendues et rien de plus, le retard tracé, le rejet motivé, le doublon absorbé, chaque alerte une seule fois dans Kafka | **15/15** |
| Panne | `sh tests/failover.sh` | Arrêt brutal du TaskManager en plein flux, puis redémarrage depuis le checkpoint : aucun doublon dans Kafka, Kafka et PostgreSQL identiques | **5/5** (2 660 opérations, 49 alertes, 0 doublon, 2 messages de transactions annulées bien filtrés) |
| Performance | `docker compose --profile test run --rm tests python perf_check.py 50000` | Débit sur une rafale et latence de détection en régime normal | voir ci-dessous |

Performances mesurées sur un PC portable (Windows 11, 16 Go de RAM, tout dans Docker, parallélisme 3) :
- **Débit** : rafale de 50 000 opérations absorbée par les deux jobs en 12,8 s, soit **environ 3 900 op/s de bout en bout**.
- **Latence de détection** (règle MONTANT_ELEVE) : **médiane 2,6 s, p95 4,8 s**. Cette latence vient surtout des checkpoints de 5 s, car les alertes Kafka transactionnelles ne deviennent visibles qu'à leur validation.

### Optimisation faite grâce au test de charge
La première mesure (100 000 opérations) a montré un goulot : la règle RAFALE (`OVER`) et `MATCH_RECOGNIZE` ne traitaient qu'environ **13 opérations/s**. Les métriques Flink indiquaient un *busy time* d'environ 900 ms/s sur ces opérateurs, et du *backpressure* sur la source.

Deux corrections :
1. **Filtrer avant `MATCH_RECOGNIZE`.** L'ancien motif `A Z*? B` gardait en mémoire toutes les opérations de chaque compte pendant 5 min. La séquence ne reçoit plus que les opérations candidates (< 1 000 ou ≥ 2 000 000), environ 1 % du flux, avec le motif `A B`.
2. **État en mémoire pour le job de détection.** RocksDB sérialise chaque accès à l'état, ce qui coûtait cher aux fenêtres `OVER`.

Après ces corrections, le pipeline traite des milliers d'opérations par seconde, et le test bout en bout reste à 15/15.

---

## Limites et leçons

- **Horloge** : un décalage de 33 s de l'horloge Windows (aucune source NTP configurée) a d'abord fait échouer les tests. Les opérations datées « dans le futur » poussaient le watermark trop loin, et tout le reste passait pour du retard. En production, il faudrait rejeter ou borner les heures d'événement trop en avance.
- **Compromis latence / garanties** : des checkpoints plus fréquents réduiraient la latence, au prix d'une charge plus élevée.
- **Installation de démonstration** : un seul broker Kafka, un seul TaskManager, pas de haute disponibilité du JobManager, stockage des checkpoints sur un volume local. En production : plusieurs brokers (réplication 3), JobManager HA, checkpoints sur stockage objet (S3 ou MinIO), déploiement Kubernetes.
- **Règles** : les seuils sont fixes et illustratifs. Ils viendraient d'un référentiel de conformité.

---

## Arborescence

```
connector-redis/   Connecteur Flink « redis-lookup » (Java 17, Maven)
flink/             Image Flink, jobs SQL (01_ingestion.sql, 02_detection.sql), script de soumission
producer/          Simulateur d'opérations (Python, aiokafka)
postgres/          Schéma : alertes, KPI, rejets, retards, doublons, vue de latence
redis/             Référentiels : pays à risque, listes de sanctions
dashboard/         Tableau de bord : backend FastAPI et frontend React (Vite, Recharts)
docs/              Capture d'écran
tests/             Tests bout en bout, panne / exactly-once, performance
```

Auteur : Louis Lucien MENDY
