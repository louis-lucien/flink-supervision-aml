"""Écoute des topics produits par Flink et diffusion aux tableaux de bord.

- `alertes` : alertes détectées par le job 2 ;
- `transactions-propres` : flux nettoyé par le job 1, affiché en direct.

Les deux topics sont écrits par Flink en transactions Kafka : on lit en `read_committed`, donc on
ne voit que ce que Flink a validé à un checkpoint (aucun message d'une transaction annulée).
Pas de groupe de consommateurs : le tableau de bord n'est qu'un spectateur, il commence à la fin
du topic et ne gêne pas les jobs. L'historique des alertes est lu dans PostgreSQL.

Les dernières transactions sont gardées en mémoire avec un numéro croissant (seq) : un tableau de
bord qui se reconnecte avec ?since=<seq> récupère celles qu'il a manquées.
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections import deque
from contextlib import suppress
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaConnectionError

from .broadcaster import Broadcaster
from .config import Settings

log = logging.getLogger(__name__)

RING_SIZE = 5000


def flink_ts(value: str | None) -> str | None:
    """Flink écrit les TIMESTAMP(3) au format « 2026-12-25 10:00:00.123 » (UTC) : conversion en ISO 8601."""
    if not value:
        return value
    return value.replace(" ", "T") + ("" if value.endswith("Z") else "Z")


def parse_alert(raw: bytes) -> dict:
    a = json.loads(raw)
    a["heure_evenement"] = flink_ts(a.get("heure_evenement"))
    a["detectee_le"] = flink_ts(a.get("detectee_le"))
    a.update(statut="OUVERTE", operateur=None, commentaire=None, acquittee_le=None)
    return a


def parse_transaction(raw: bytes, seq: int) -> dict:
    t = json.loads(raw)
    ts = datetime.fromtimestamp(t["event_ms"] / 1000, tz=timezone.utc)
    return {
        "seq": seq,
        "tx_id": t["tx_id"],
        "ts": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "sender": t["sender"],
        "sender_name": t["sender_name"],
        "receiver": t["receiver"],
        "receiver_name": t["receiver_name"],
        "amount": t["amount"],
        "channel": t["channel"],
        "country_from": t["country_from"],
        "country_to": t["country_to"],
        "src_partition": t.get("src_partition"),
        "src_offset": t.get("src_offset"),
    }


class KafkaFeed:
    def __init__(self, settings: Settings, broadcaster: Broadcaster) -> None:
        self._settings = settings
        self._broadcaster = broadcaster
        self._tasks: list[asyncio.Task] = []
        self.ring: deque[dict] = deque(maxlen=RING_SIZE)
        self.seq = 0
        self.received = {"transactions": 0, "alertes": 0}
        self.connected = False

    async def start(self) -> None:
        self._tasks = [
            asyncio.create_task(self._run(self._settings.topic_clean, self._on_transaction), name="feed-tx"),
            asyncio.create_task(self._run(self._settings.topic_alerts, self._on_alert), name="feed-alertes"),
        ]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    def since(self, seq: int) -> tuple[list[dict], bool]:
        """Transactions de numéro > seq. Le booléen indique si une partie a déjà quitté la mémoire."""
        items = [t for t in self.ring if t["seq"] > seq]
        gap = bool(self.ring) and seq < self.ring[0]["seq"] - 1
        return items, gap

    def _on_transaction(self, raw: bytes) -> None:
        self.seq += 1
        tx = parse_transaction(raw, self.seq)
        self.ring.append(tx)
        self.received["transactions"] += 1
        self._broadcaster.publish({"type": "transaction", "data": tx})

    def _on_alert(self, raw: bytes) -> None:
        self.received["alertes"] += 1
        self._broadcaster.publish({"type": "alert", "data": parse_alert(raw)})

    async def _run(self, topic: str, handler) -> None:
        while True:
            consumer = AIOKafkaConsumer(
                topic,
                bootstrap_servers=self._settings.kafka_bootstrap,
                isolation_level="read_committed",
                auto_offset_reset="latest",
                enable_auto_commit=False,
            )
            try:
                await consumer.start()
                self.connected = True
                log.info("Écoute du topic %s", topic)
                async for msg in consumer:
                    try:
                        handler(msg.value)
                    except (ValueError, KeyError, TypeError) as exc:
                        log.warning("Message illisible sur %s (offset %s) : %s", topic, msg.offset, exc)
            except asyncio.CancelledError:
                raise
            except (KafkaConnectionError, Exception) as exc:
                self.connected = False
                log.warning("Lecture de %s interrompue (%s), nouvel essai dans 2 s", topic, exc)
                await asyncio.sleep(2)
            finally:
                with suppress(Exception):
                    await consumer.stop()
