"""État des jobs Flink (API REST du JobManager) et retard des groupes de consommateurs Kafka."""
from __future__ import annotations

import logging

import httpx
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from .config import FLINK_GROUPS, Settings

log = logging.getLogger(__name__)


class FlinkMonitor:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._http = httpx.AsyncClient(base_url=settings.flink_rest, timeout=3)

    async def jobs(self) -> list[dict] | None:
        try:
            overview = (await self._http.get("/jobs/overview")).json()["jobs"]
            # Un même nom peut apparaître plusieurs fois (anciennes exécutions annulées) : on garde la plus récente.
            latest: dict[str, dict] = {}
            for job in overview:
                if job["name"] not in latest or job["start-time"] > latest[job["name"]]["start-time"]:
                    latest[job["name"]] = job
            result = []
            for name, job in sorted(latest.items()):
                info = {"name": name, "state": job["state"], "start_time": job["start-time"],
                        "duration_ms": job["duration"], "checkpoint": None}
                if job["state"] == "RUNNING":
                    cp = (await self._http.get(f"/jobs/{job['jid']}/checkpoints")).json()
                    done = (cp.get("latest") or {}).get("completed") or {}
                    restored = (cp.get("latest") or {}).get("restored") or {}
                    info["checkpoint"] = {
                        "completed": cp["counts"]["completed"],
                        "failed": cp["counts"]["failed"],
                        "last_id": done.get("id"),
                        "last_duration_ms": done.get("end_to_end_duration"),
                        "last_size": done.get("checkpointed_size", done.get("state_size")),
                        "last_at": done.get("latest_ack_timestamp"),
                        "restored_id": restored.get("id"),
                    }
                result.append(info)
            return result
        except Exception as exc:  # Flink indisponible : le tableau de bord continue de fonctionner
            log.warning("API Flink injoignable : %s", exc)
            return None

    async def stop(self) -> None:
        await self._http.aclose()


class LagMonitor:
    """lag = somme sur les partitions de (offset de fin − offset validé par le groupe du job).
    Les jobs Flink valident leurs offsets à chaque checkpoint : quelques dizaines de messages
    de retard en permanence sont normaux (marqueurs de transaction compris)."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._admin: AIOKafkaAdminClient | None = None
        self._probe: AIOKafkaConsumer | None = None

    async def _ensure_started(self) -> None:
        if self._admin is None:
            admin = AIOKafkaAdminClient(bootstrap_servers=self._settings.kafka_bootstrap)
            await admin.start()
            self._admin = admin
        if self._probe is None:
            probe = AIOKafkaConsumer(bootstrap_servers=self._settings.kafka_bootstrap, enable_auto_commit=False)
            await probe.start()
            self._probe = probe

    async def lags(self) -> dict[str, int | None]:
        result: dict[str, int | None] = {}
        try:
            await self._ensure_started()
        except Exception as exc:
            log.warning("Kafka injoignable pour la mesure du lag : %s", exc)
            return {job: None for job, _, _ in FLINK_GROUPS}
        for job, group, topic in FLINK_GROUPS:
            try:
                partitions = self._probe.partitions_for_topic(topic)
                if not partitions:
                    await self._probe.topics()
                    partitions = self._probe.partitions_for_topic(topic) or set()
                tps = [TopicPartition(topic, p) for p in partitions]
                ends = await self._probe.end_offsets(tps)
                committed = await self._admin.list_consumer_group_offsets(group)
                total = 0
                for tp in tps:
                    meta = committed.get(tp)
                    done = meta.offset if meta is not None and meta.offset >= 0 else 0
                    total += max(0, ends[tp] - done)
                result[job] = total
            except Exception as exc:
                log.warning("Mesure du lag impossible (%s) : %s", group, exc)
                result[job] = None
        return result

    async def stop(self) -> None:
        if self._probe:
            await self._probe.stop()
        if self._admin:
            await self._admin.close()
