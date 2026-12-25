"""Lecture des tables écrites par Flink + suivi du traitement des alertes par les opérateurs.

Les tables `alertes`, `kpi_minute`, `rejets`, `evenements_en_retard` et `doublons` appartiennent à Flink :
le tableau de bord ne fait que les lire. Le suivi des opérateurs (acquittement) est rangé dans une table
à part, `traitement_alertes` : si Flink rejoue une alerte après une panne (upsert), l'acquittement
n'est pas écrasé.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

import asyncpg

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS traitement_alertes (
    alert_id     TEXT PRIMARY KEY,
    operateur    TEXT NOT NULL,
    commentaire  TEXT,
    acquittee_le TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

ALERT_SELECT = """
SELECT a.alert_id, a.regle, a.gravite, a.compte, a.tx_id, a.montant, a.heure_evenement, a.details,
       a.detectee_le, t.operateur, t.commentaire, t.acquittee_le,
       CASE WHEN t.alert_id IS NULL THEN 'OUVERTE' ELSE 'ACQUITTEE' END AS statut
FROM alertes a LEFT JOIN traitement_alertes t USING (alert_id)
"""


async def create_pool(dsn: str) -> asyncpg.Pool:
    for attempt in range(1, 61):
        try:
            pool = await asyncpg.create_pool(dsn, min_size=1, max_size=5)
            break
        except (OSError, asyncpg.PostgresError) as exc:
            log.warning("PostgreSQL indisponible (essai %d) : %s", attempt, exc)
            await asyncio.sleep(2)
    else:
        raise RuntimeError("PostgreSQL injoignable")
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA)
    return pool


def iso(value):
    """Les colonnes TIMESTAMP de Flink sont en UTC sans fuseau : on l'ajoute pour le navigateur."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat().replace("+00:00", "Z")
    return value


def to_json(record) -> dict:
    return {k: iso(v) for k, v in dict(record).items()}


async def fetch_alerts(pool, statut: str | None, limit: int) -> list[dict]:
    where = ""
    if statut == "OUVERTE":
        where = "WHERE t.alert_id IS NULL"
    elif statut == "ACQUITTEE":
        where = "WHERE t.alert_id IS NOT NULL"
    rows = await pool.fetch(f"{ALERT_SELECT} {where} ORDER BY a.detectee_le DESC LIMIT $1", limit)
    return [to_json(r) for r in rows]


async def get_alert(pool, alert_id: str):
    row = await pool.fetchrow(f"{ALERT_SELECT} WHERE a.alert_id = $1", alert_id)
    return to_json(row) if row else None


async def ack_alert(pool, alert_id: str, operateur: str, commentaire: str | None) -> str:
    """Renvoie 'ok', 'absente' ou 'deja'."""
    async with pool.acquire() as conn:
        if not await conn.fetchval("SELECT 1 FROM alertes WHERE alert_id = $1", alert_id):
            return "absente"
        done = await conn.fetchval(
            "INSERT INTO traitement_alertes (alert_id, operateur, commentaire) VALUES ($1, $2, $3) "
            "ON CONFLICT (alert_id) DO NOTHING RETURNING 1",
            alert_id, operateur, commentaire,
        )
    return "ok" if done else "deja"


async def fetch_kpi(pool, minutes: int = 15) -> list[dict]:
    """Agrégats par minute et par canal calculés par Flink (fenêtre TUMBLE)."""
    rows = await pool.fetch(
        "SELECT debut_minute, canal, nb_operations, volume, montant_max FROM kpi_minute "
        "WHERE debut_minute > (now() AT TIME ZONE 'UTC') - make_interval(mins => $1) ORDER BY debut_minute",
        minutes,
    )
    return [to_json(r) for r in rows]


async def fetch_stats(pool) -> dict:
    """Requêtes bornées, exécutées toutes les 2 s."""
    async with pool.acquire() as conn:
        open_rows = await conn.fetch(
            "SELECT a.gravite, count(*) AS n FROM alertes a "
            "LEFT JOIN traitement_alertes t USING (alert_id) WHERE t.alert_id IS NULL GROUP BY a.gravite"
        )
        open_by_rule = await conn.fetch(
            "SELECT a.regle, count(*) AS n FROM alertes a "
            "LEFT JOIN traitement_alertes t USING (alert_id) WHERE t.alert_id IS NULL GROUP BY a.regle"
        )
        total_alerts = await conn.fetchval("SELECT count(*) FROM alertes")
        oldest_critical = await conn.fetchval(
            "SELECT min(a.detectee_le) FROM alertes a LEFT JOIN traitement_alertes t USING (alert_id) "
            "WHERE t.alert_id IS NULL AND a.gravite = 'CRITIQUE'"
        )
        rejets = await conn.fetch("SELECT motif, count(*) AS n FROM rejets GROUP BY motif ORDER BY n DESC")
        retards = await conn.fetchrow(
            "SELECT count(*) AS n, coalesce(max(retard_s), 0) AS max_s FROM evenements_en_retard"
        )
        doublons = await conn.fetchrow("SELECT count(*) AS n, coalesce(sum(copies - 1), 0) AS copies FROM doublons")
        latence = await conn.fetch(
            """
            SELECT regle, count(*) AS n,
                   percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM detectee_le - heure_evenement)) AS p50,
                   percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM detectee_le - heure_evenement)) AS p95
            FROM alertes
            WHERE detectee_le > (now() AT TIME ZONE 'UTC') - interval '15 minutes'
            GROUP BY regle ORDER BY regle
            """
        )
    open_alerts = {"CRITIQUE": 0, "MAJEURE": 0, "MINEURE": 0}
    open_alerts.update({r["gravite"]: r["n"] for r in open_rows})
    return {
        "open_alerts": open_alerts,
        "open_by_rule": {r["regle"]: r["n"] for r in open_by_rule},
        "total_alerts": total_alerts,
        "oldest_critical": iso(oldest_critical),
        "quality": {
            "rejets": [{"motif": r["motif"], "n": r["n"]} for r in rejets],
            "retards": retards["n"],
            "retard_max_s": retards["max_s"],
            "doublons": doublons["n"],
            "copies_ecartees": int(doublons["copies"]),
        },
        "latency": [
            {"regle": r["regle"], "n": r["n"], "p50": round(r["p50"], 2), "p95": round(r["p95"], 2)}
            for r in latence
        ],
    }
