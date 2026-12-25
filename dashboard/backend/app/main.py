"""API du tableau de bord : affiche ce que Flink détecte. Aucune règle métier ici.

Documentation interactive : http://localhost:8002/docs
"""
from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from typing import Literal

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from . import db
from .broadcaster import CLOSE, Broadcaster
from .config import settings
from .flink_status import FlinkMonitor, LagMonitor
from .kafka_feed import KafkaFeed

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
log = logging.getLogger("dashboard")


class State:
    pool = None
    broadcaster: Broadcaster
    feed: KafkaFeed
    flink: FlinkMonitor
    lag: LagMonitor
    ws_outage_until: float = 0.0


state = State()


async def current_status() -> dict:
    jobs, lags, stats = await asyncio.gather(state.flink.jobs(), state.lag.lags(), db.fetch_stats(state.pool))
    return {
        "server_time": datetime.now(timezone.utc).isoformat(),
        "jobs": jobs,
        "lags": lags,
        "stats": stats,
        "feed": {"connected": state.feed.connected, "received": state.feed.received, "last_seq": state.feed.seq},
        "ws_clients": state.broadcaster.count,
        "ws_outage_remaining": max(0, round(state.ws_outage_until - time.monotonic())),
    }


async def status_loop() -> None:
    """Toutes les 2 s : état de Flink, retards, qualité des données. Sert aussi de battement de cœur."""
    tick = 0
    while True:
        try:
            state.broadcaster.publish({"type": "status", "data": await current_status()})
            if tick % 5 == 0:  # les KPI par minute changent peu : toutes les 10 s
                state.broadcaster.publish({"type": "kpi", "data": await db.fetch_kpi(state.pool)})
        except Exception:
            log.exception("Échec de la diffusion du statut")
        tick += 1
        await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    state.pool = await db.create_pool(settings.database_url)
    state.broadcaster = Broadcaster()
    state.feed = KafkaFeed(settings, state.broadcaster)
    state.flink = FlinkMonitor(settings)
    state.lag = LagMonitor(settings)
    await state.feed.start()
    task = asyncio.create_task(status_loop())
    yield
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task
    await state.feed.stop()
    await state.flink.stop()
    await state.lag.stop()
    await state.pool.close()


app = FastAPI(
    title="Tableau de bord AML/CFT · Flink",
    description="Visualisation des alertes détectées par les jobs Flink SQL, de la qualité du flux et de l'état des jobs.",
    version="1.0.0",
    lifespan=lifespan,
)
app.add_middleware(CORSMiddleware, allow_origins=list(settings.cors_origins), allow_methods=["*"], allow_headers=["*"])


class AckRequest(BaseModel):
    operator: str = Field(min_length=1, max_length=100)
    comment: str | None = Field(default=None, max_length=500)


class OutageRequest(BaseModel):
    seconds: int = Field(default=15, ge=1, le=120)


@app.get("/api/health", tags=["système"])
async def health():
    return {"status": "ok"}


@app.get("/api/status", tags=["système"])
async def get_status():
    return await current_status()


@app.get("/api/transactions", tags=["flux"])
async def list_transactions(limit: int = Query(default=2000, ge=1, le=5000)):
    """Dernières transactions du flux propre reçues par le tableau de bord (mémoire)."""
    return list(state.feed.ring)[-limit:]


@app.get("/api/kpi", tags=["flux"])
async def list_kpi(minutes: int = Query(default=15, ge=1, le=240)):
    """Agrégats par minute et par canal, calculés par Flink."""
    return await db.fetch_kpi(state.pool, minutes)


@app.get("/api/alerts", tags=["alertes"])
async def list_alerts(
    statut: Literal["OUVERTE", "ACQUITTEE"] | None = None,
    limit: int = Query(default=300, ge=1, le=2000),
):
    return await db.fetch_alerts(state.pool, statut, limit)


@app.post("/api/alerts/{alert_id}/ack", tags=["alertes"])
async def acknowledge_alert(alert_id: str, body: AckRequest):
    operator = body.operator.strip()
    if not operator:
        raise HTTPException(422, "Le nom de l'opérateur est obligatoire")
    result = await db.ack_alert(state.pool, alert_id, operator, (body.comment or "").strip() or None)
    if result == "absente":
        raise HTTPException(404, "Alerte introuvable")
    if result == "deja":
        raise HTTPException(409, "Alerte déjà acquittée")
    data = await db.get_alert(state.pool, alert_id)
    state.broadcaster.publish({"type": "alert", "data": data})
    log.info("Alerte %s acquittée par %s", alert_id, operator)
    return data


@app.post("/api/simulation/ws-outage", tags=["simulation"])
async def simulate_ws_outage(body: OutageRequest):
    """Coupe les WebSocket pendant `seconds`. Flink et Kafka continuent : à la reconnexion,
    le tableau de bord récupère les transactions manquées et recharge les alertes."""
    state.ws_outage_until = time.monotonic() + body.seconds
    n = state.broadcaster.disconnect_all("Coupure réseau simulée")
    return {"disconnected": n, "seconds": body.seconds}


@app.websocket("/ws")
async def websocket_feed(websocket: WebSocket, since: int | None = None):
    if time.monotonic() < state.ws_outage_until:
        await websocket.close(code=1013)
        return
    await websocket.accept()
    sub = state.broadcaster.subscribe()  # avant le rattrapage : rien n'est perdu entre les deux
    last_seq = since or 0
    try:
        replayed, gap = [], False
        if since is not None:
            replayed, gap = state.feed.since(since)
            for tx in replayed:
                await websocket.send_json({"type": "transaction", "data": tx})
            if replayed:
                last_seq = replayed[-1]["seq"]
        await websocket.send_json({"type": "replay_done", "count": len(replayed), "gap": gap, "last_seq": last_seq})
        while True:
            message = await sub.queue.get()
            if message is CLOSE or sub.close_reason:
                await websocket.close(code=4000, reason=sub.close_reason or "")
                break
            if message["type"] == "transaction":
                if message["data"]["seq"] <= last_seq:
                    continue
                last_seq = message["data"]["seq"]
            await websocket.send_json(message)
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        log.debug("Connexion WebSocket terminée : %s", exc)
    finally:
        state.broadcaster.unsubscribe(sub)
