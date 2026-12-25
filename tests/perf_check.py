"""Mesures de performance de la chaîne Flink (poste local).

1. Débit : envoie une rafale de N opérations, puis mesure le temps nécessaire aux deux jobs pour tout absorber
   (retard des groupes de consommateurs Flink revenu à zéro).
2. Latence de détection, en régime normal : envoie des opérations de montant élevé à intervalle régulier
   et mesure, pour chacune, le délai entre l'heure de l'opération et l'alerte enregistrée par Flink.

Lancement : docker compose --profile test run --rm tests python perf_check.py [N]
"""
from __future__ import annotations

import asyncio
import json
import os
import statistics
import sys
import time
import uuid

import psycopg
from aiokafka import AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka import AIOKafkaConsumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:39092")
PG_DSN = os.getenv("PG_DSN", "postgresql://postgres:postgres@localhost:5434/supervision")
N = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000
RUN = uuid.uuid4().hex[:6].upper()


def op(i: int, amount: int, now: int) -> dict:
    return {"tx_id": f"PERF{RUN}-{i}", "event_ms": now, "sender": f"PERF{RUN}{i % 10000:05d}",
            "sender_name": "Compte perf", "receiver": "SN00000000", "receiver_name": "Beneficiaire",
            "amount": amount, "currency": "XOF", "channel": "MOBILE_MONEY", "country_from": "SN", "country_to": "SN"}


async def lag(admin: AIOKafkaAdminClient, consumer: AIOKafkaConsumer, group: str, topic: str) -> int:
    offsets = await admin.list_consumer_group_offsets(group)
    parts = [TopicPartition(topic, p) for p in consumer.partitions_for_topic(topic) or set()]
    end = await consumer.end_offsets(parts)
    return sum(end[p] - (offsets[p].offset if p in offsets else 0) for p in parts)


async def throughput() -> None:
    prod = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", enable_idempotence=True, linger_ms=50,
                            max_batch_size=262144, value_serializer=lambda v: json.dumps(v).encode(),
                            key_serializer=lambda k: k.encode())
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    cons = AIOKafkaConsumer(bootstrap_servers=BOOTSTRAP)
    await asyncio.gather(prod.start(), admin.start(), cons.start())
    try:
        t0 = time.time()
        futures = []
        for i in range(N):
            m = op(i, 1000 + i % 40000, int(time.time() * 1000))
            futures.append(await prod.send("transactions", value=m, key=m["sender"]))
        await asyncio.gather(*futures)
        t_sent = time.time()
        print(f"  {N} opérations publiées en {t_sent - t0:.1f} s ({N / (t_sent - t0):,.0f} op/s côté producteur)")
        while True:
            l1 = await lag(admin, cons, "aml-ingestion", "transactions")
            l2 = await lag(admin, cons, "aml-detection", "transactions-propres")
            # Avec les transactions Kafka, un petit écart subsiste (marqueurs de validation, offsets validés
            # aux checkpoints, trafic normal du simulateur) : on considère la rafale absorbée sous 300 messages.
            if l1 < 300 and l2 < 300:
                break
            await asyncio.sleep(1)
        t_done = time.time()
        print(f"  absorbées par les deux jobs en {t_done - t0:.1f} s, soit {N / (t_done - t0):,.0f} op/s de bout en bout")
        print("  (le retard est mesuré sur les offsets validés aux checkpoints : précision ± 5 s)")
    finally:
        await asyncio.gather(prod.stop(), admin.close(), cons.stop())


async def latency(count: int = 40) -> None:
    prod = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", enable_idempotence=True,
                            value_serializer=lambda v: json.dumps(v).encode(), key_serializer=lambda k: k.encode())
    await prod.start()
    ids = []
    try:
        for i in range(count):
            m = op(10_000_000 + i, 6_000_000, int(time.time() * 1000))
            ids.append(f"MONTANT_ELEVE:{m['tx_id']}")
            await prod.send_and_wait("transactions", value=m, key=m["sender"])
            await asyncio.sleep(0.5)
    finally:
        await prod.stop()
    await asyncio.sleep(20)
    with psycopg.connect(PG_DSN) as db:
        rows = db.execute("SELECT EXTRACT(EPOCH FROM detectee_le - heure_evenement) FROM alertes WHERE alert_id = ANY(%s)",
                          (ids,)).fetchall()
    lat = sorted(float(r[0]) for r in rows)
    if not lat:
        print("  aucune alerte reçue")
        return
    p95 = lat[max(0, int(len(lat) * 0.95) - 1)]
    print(f"  {len(lat)}/{count} alertes : médiane {statistics.median(lat):.2f} s, p95 {p95:.2f} s, max {lat[-1]:.2f} s")


async def main() -> None:
    print(f"Débit (rafale de {N} opérations) :")
    await throughput()
    print("Latence de détection en régime normal (règle MONTANT_ELEVE, 1 opération toutes les 0,5 s) :")
    await latency()


if __name__ == "__main__":
    asyncio.run(main())
