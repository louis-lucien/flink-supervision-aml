"""Test de bout en bout (non-régression) de la chaîne Flink.

Envoie un jeu d'opérations contrôlé (comptes de test uniques), puis vérifie dans PostgreSQL et Kafka :
  - chaque règle produit exactement l'alerte attendue, et rien d'autre sur les comptes de test ;
  - un doublon est reconnu, et ne produit ni seconde transaction propre ni seconde alerte ;
  - des opérations envoyées dans le désordre (dans la tolérance de 5 s) sont bien traitées ;
  - une opération très en retard est écartée et tracée, sans alerte ;
  - un message invalide est rejeté avec son motif.

Lancement : docker compose --profile test run --rm tests python e2e_check.py
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import time
import uuid

import psycopg
import redis
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:39092")
PG_DSN = os.getenv("PG_DSN", "postgresql://postgres:postgres@localhost:5434/supervision")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
TIMEOUT_S = 120

RUN = uuid.uuid4().hex[:6].upper()
results: list[tuple[bool, str]] = []


def check(ok: bool, label: str) -> None:
    results.append((ok, label))
    print(f"  {'OK  ' if ok else 'ÉCHEC'} {label}", flush=True)


def acc(tag: str) -> str:
    return f"TEST{RUN}{tag}"


def tx(sender: str, amount, event_ms: int, **kw) -> dict:
    d = {
        "tx_id": str(uuid.uuid4()), "event_ms": event_ms, "sender": sender, "sender_name": "Compte de test",
        "receiver": "SN00000000", "receiver_name": "Beneficiaire Test", "amount": amount, "currency": "XOF",
        "channel": "VIREMENT", "country_from": "SN", "country_to": "SN",
    }
    d.update(kw)
    return d


async def topic_records(topic: str) -> list[dict]:
    """Lit tout le topic, uniquement les transactions Kafka validées (read_committed)."""
    c = AIOKafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False, isolation_level="read_committed",
                         value_deserializer=lambda v: json.loads(v))
    await c.start()
    try:
        parts = [TopicPartition(topic, p) for p in (c.partitions_for_topic(topic) or set())]
        c.assign(parts)
        await c.seek_to_beginning(*parts)
        end = await c.end_offsets(parts)
        out = []
        async def remaining() -> bool:
            for p in parts:
                if await c.position(p) < end[p]:
                    return True
            return False

        while await remaining():
            batch = await c.getmany(timeout_ms=2000, max_records=5000)
            if not batch:
                break
            for recs in batch.values():
                out.extend(r.value for r in recs)
        return out
    finally:
        await c.stop()


async def main() -> int:
    print(f"Lot de test {RUN}")
    r = redis.Redis(host=REDIS_HOST, decode_responses=True)
    r.hset(f"compte:{acc('K')}", mapping={"kyc": "N1", "plafond": 1_000_000})

    now = int(time.time() * 1000)
    m1 = tx(acc("M"), 7_000_000, now)                                     # montant élevé (+ un doublon)
    f = [tx(acc("F"), 950_000 + i, now + i * 1000) for i in range(3)]      # fractionnement, envoyé dans le désordre
    rf = [tx(acc("R"), 10_000 + i, now + i * 700, channel="MOBILE_MONEY") for i in range(8)]  # rafale
    t_small = tx(acc("T"), 500, now, channel="CARTE")                      # test puis gros
    t_big = tx(acc("T"), 2_500_000, now + 3000, channel="CARTE")
    p = tx(acc("P"), 300_000, now, country_to="KP")                        # pays à risque
    s = tx(acc("S"), 400_000, now, receiver_name="  nova   SHADOW trading ")  # sanctions (nom non normalisé)
    k = tx(acc("K"), 1_500_000, now)                                       # plafond KYC N1 dépassé
    late = tx(acc("L"), 8_000_000, now - 120_000)                          # très en retard : écarté
    bad = tx(acc("B"), -5, now)                                            # invalide
    normal = tx(acc("N"), 20_000, now)                                     # témoin : aucune alerte

    expected = {
        f"MONTANT_ELEVE:{m1['tx_id']}",
        f"FRACTIONNEMENT:{f[2]['tx_id']}",
        f"RAFALE:{rf[7]['tx_id']}",
        f"TEST_PUIS_GROS:{t_big['tx_id']}",
        f"PAYS_A_RISQUE:{p['tx_id']}",
        f"LISTE_SANCTIONS:{s['tx_id']}",
        f"PLAFOND_KYC:{k['tx_id']}",
    }

    prod = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", enable_idempotence=True,
                            value_serializer=lambda v: json.dumps(v).encode(), key_serializer=lambda x: x.encode())
    await prod.start()
    try:
        order = [m1, f[2], f[0], f[1], *rf, t_small, t_big, p, s, k, late, bad, normal, m1]  # m1 envoyé deux fois
        for msg in order:
            await prod.send_and_wait("transactions", value=msg, key=msg["sender"])
    finally:
        await prod.stop()
    print(f"{len(order)} messages envoyés ; attente des résultats (au plus {TIMEOUT_S} s)…")

    prefix = f"TEST{RUN}%"
    deadline = time.time() + TIMEOUT_S
    with psycopg.connect(PG_DSN, autocommit=True) as db:
        def alert_ids() -> set[str]:
            return {row[0] for row in db.execute("SELECT alert_id FROM alertes WHERE compte LIKE %s", (prefix,))}

        def pending() -> bool:
            late_ok = db.execute("SELECT 1 FROM evenements_en_retard WHERE tx_id = %s", (late["tx_id"],)).fetchone()
            bad_ok = db.execute("SELECT 1 FROM rejets WHERE tx_id = %s", (bad["tx_id"],)).fetchone()
            dup_ok = db.execute("SELECT 1 FROM doublons WHERE tx_id = %s", (m1["tx_id"],)).fetchone()
            return not (expected <= alert_ids() and late_ok and bad_ok and dup_ok)

        while pending() and time.time() < deadline:
            await asyncio.sleep(2)
        elapsed = TIMEOUT_S - max(0, deadline - time.time())
        print(f"Résultats disponibles après ~{elapsed:.0f} s ; 15 s d'observation supplémentaires…")
        await asyncio.sleep(15)

        got = alert_ids()
        for aid in sorted(expected):
            check(aid in got, f"alerte attendue : {aid.split(':')[0]}")
        check(got == expected, f"aucune alerte en trop sur les comptes de test ({len(got)} / {len(expected)})")
        check(not any(a.endswith(late["tx_id"]) for a in got), "opération très en retard : aucune alerte")

        row = db.execute("SELECT retard_s FROM evenements_en_retard WHERE tx_id = %s", (late["tx_id"],)).fetchone()
        check(row is not None, f"opération en retard tracée ({row[0] if row else '?'} s après le watermark)")
        row = db.execute("SELECT motif FROM rejets WHERE tx_id = %s", (bad["tx_id"],)).fetchone()
        check(row is not None and row[0] == "MONTANT_NEGATIF_OU_NUL", f"message invalide rejeté (motif {row[0] if row else '?'})")
        row = db.execute("SELECT copies FROM doublons WHERE tx_id = %s", (m1["tx_id"],)).fetchone()
        check(row is not None and row[0] == 2, f"doublon reconnu ({row[0] if row else '?'} copies reçues)")

    propres = await topic_records("transactions-propres")
    n_m1 = sum(1 for x in propres if x.get("tx_id") == m1["tx_id"])
    check(n_m1 == 1, f"doublon absorbé : 1 seule copie dans transactions-propres (trouvé {n_m1})")
    check(not any(x.get("tx_id") == late["tx_id"] for x in propres), "opération en retard absente du flux propre")

    alertes = await topic_records("alertes")
    mine = [a["alert_id"] for a in alertes if str(a.get("compte", "")).startswith(f"TEST{RUN}")]
    check(sorted(mine) == sorted(expected), f"topic Kafka « alertes » : chaque alerte exactement une fois ({len(mine)})")

    ok = all(o for o, _ in results)
    print(f"\n{sum(o for o, _ in results)}/{len(results)} contrôles réussis : {'SUCCÈS' if ok else 'ÉCHEC'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
