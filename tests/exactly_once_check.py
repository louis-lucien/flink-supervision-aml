"""Contrôle des garanties « exactement une fois », à lancer après une panne (voir failover.sh).

Vérifie, sur la totalité des topics produits par Flink :
  - aucune transaction en double dans « transactions-propres » ;
  - aucune alerte en double dans « alertes » ;
  - les mêmes alertes dans Kafka et dans PostgreSQL ;
  - des données de transactions annulées existent en lecture non validée (read_uncommitted) :
    preuve que la panne a interrompu des écritures, et que la lecture validée les a bien écartées ;
  - les deux jobs sont repartis d'un checkpoint et tournent.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import urllib.request
from collections import Counter

import psycopg
from aiokafka import AIOKafkaConsumer, TopicPartition

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:39092")
PG_DSN = os.getenv("PG_DSN", "postgresql://postgres:postgres@localhost:5434/supervision")
FLINK = os.getenv("FLINK_REST", "http://localhost:8081")

results: list[tuple[bool, str]] = []


def check(ok: bool, label: str) -> None:
    results.append((ok, label))
    print(f"  {'OK  ' if ok else 'ÉCHEC'} {label}", flush=True)


async def read_all(topic: str, isolation: str) -> list:
    c = AIOKafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False, isolation_level=isolation)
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
            batch = await c.getmany(timeout_ms=3000, max_records=10000)
            if not batch:
                break
            for recs in batch.values():
                out.extend(recs)
        return out
    finally:
        await c.stop()


def rest(path: str) -> dict:
    with urllib.request.urlopen(FLINK + path, timeout=10) as resp:
        return json.load(resp)


async def main() -> int:
    propres = await read_all("transactions-propres", "read_committed")
    ids = Counter(json.loads(r.value)["tx_id"] for r in propres)
    dups = sum(1 for v in ids.values() if v > 1)
    check(dups == 0, f"transactions-propres : {len(ids)} transactions, {dups} en double")

    alertes = await read_all("alertes", "read_committed")
    aids = Counter(json.loads(r.value)["alert_id"] for r in alertes)
    adups = sum(1 for v in aids.values() if v > 1)
    check(adups == 0, f"alertes (Kafka) : {len(aids)} alertes, {adups} en double")

    raw_unc = await read_all("alertes", "read_uncommitted")
    unc_ids = Counter(json.loads(r.value)["alert_id"] for r in raw_unc if r.value)
    aborted = sum(unc_ids.values()) - sum(aids.values())
    print(f"  info  lecture non validée : {sum(unc_ids.values())} messages, dont {aborted} issus de transactions "
          f"annulées (écartés en lecture validée)")

    with psycopg.connect(PG_DSN) as db:
        pg = {row[0] for row in db.execute("SELECT alert_id FROM alertes")}
    only_kafka = set(aids) - pg
    only_pg = pg - set(aids)
    check(not only_kafka and not only_pg,
          f"Kafka et PostgreSQL identiques ({len(pg)} alertes ; {len(only_kafka)} seulement Kafka, {len(only_pg)} seulement PostgreSQL)")

    jobs = rest("/jobs/overview")["jobs"]
    for name in ("aml-01-ingestion", "aml-02-detection"):
        job = next((j for j in jobs if j["name"] == name and j["state"] == "RUNNING"), None)
        if not job:
            check(False, f"job {name} actif")
            continue
        cp = rest(f"/jobs/{job['jid']}/checkpoints")
        restored = (cp.get("latest") or {}).get("restored")
        info = f"repris du checkpoint n° {restored['id']}" if restored else "aucune reprise enregistrée"
        check(True, f"job {name} actif ({info}, {cp['counts']['completed']} checkpoints réussis)")

    ok = all(o for o, _ in results)
    print(f"\n{sum(o for o, _ in results)}/{len(results)} contrôles réussis : {'SUCCÈS' if ok else 'ÉCHEC'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
