"""Simulateur de transactions financières pour la chaîne Flink.

Publie un flux continu dans le topic Kafka « transactions », avec les défauts d'un vrai flux amont :
  - désordre : une partie des opérations arrive avec 0,5 à 4 s de décalage (toléré par le watermark de 5 s) ;
  - retards : quelques opérations arrivent 30 à 120 s après leur heure réelle (écartées et tracées par Flink) ;
  - doublons : des opérations sont renvoyées une seconde fois, comme après une relance réseau ;
  - messages invalides : montant absent ou négatif, devise inattendue.
Injecte aussi, à intervalle régulier, un scénario suspect pour chacune des règles AML.
Publie enfin le référentiel clients (niveau KYC et plafond) dans Redis, comme le ferait le système amont.

Variables : KAFKA_BOOTSTRAP, KAFKA_TOPIC, REDIS_HOST, RATE, SCENARIO_EVERY,
            DISORDER_RATIO, LATE_RATIO, DUP_RATIO, INVALID_RATIO.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import time
import uuid
from collections import Counter

import redis.asyncio as aioredis
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:39092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
RATE = float(os.getenv("RATE", "8"))
SCENARIO_EVERY = float(os.getenv("SCENARIO_EVERY", "12"))
DISORDER_RATIO = float(os.getenv("DISORDER_RATIO", "0.10"))
LATE_RATIO = float(os.getenv("LATE_RATIO", "0.003"))
DUP_RATIO = float(os.getenv("DUP_RATIO", "0.02"))
INVALID_RATIO = float(os.getenv("INVALID_RATIO", "0.003"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s producteur : %(message)s")
log = logging.getLogger(__name__)

FIRST_NAMES = ["Aminata", "Moussa", "Fatou", "Ousmane", "Awa", "Ibrahima", "Mariama", "Cheikh",
               "Khady", "Mamadou", "Ndeye", "Abdoulaye", "Seynabou", "Babacar", "Aissatou", "Modou"]
LAST_NAMES = ["Diop", "Ndiaye", "Fall", "Sow", "Diallo", "Faye", "Ba", "Gueye",
              "Sarr", "Cisse", "Mbaye", "Thiam", "Kane", "Sy", "Niang", "Seck"]
CHANNELS = ["MOBILE_MONEY"] * 6 + ["VIREMENT"] * 2 + ["CARTE", "GUICHET"]
DESTINATIONS = ["SN"] * 16 + ["ML", "GN", "CI", "GM", "MR", "FR"]
HIGH_RISK = ["KP", "IR", "MM"]
SANCTIONED = ["Alpha Ecran Holding", "Nova  Shadow Trading", "delta offshore services"]  # casse et espaces variables
KYC = [("N1", 1_000_000, 0.2), ("N2", 3_000_000, 0.5), ("N3", 10_000_000, 0.3)]

rng = random.Random()
ACCOUNTS = [
    (f"SN{rng.randrange(10**7, 10**8)}", f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}")
    for _ in range(300)
]


def now_ms() -> int:
    return int(time.time() * 1000)


def make_tx(sender=None, receiver=None, amount=None, channel=None, country_to=None,
            receiver_name=None, event_ms=None) -> dict:
    sender = sender or rng.choice(ACCOUNTS)
    receiver = receiver or rng.choice([a for a in ACCOUNTS if a != sender])
    if amount is None:
        roll = rng.random()
        if roll < 0.70:
            amount = rng.randrange(1_000, 50_000, 5)
        elif roll < 0.97:
            amount = rng.randrange(50_000, 800_000, 5)
        else:
            amount = rng.randrange(1_000_000, 3_000_000, 5)
    return {
        "tx_id": str(uuid.uuid4()),
        "event_ms": event_ms or now_ms(),
        "sender": sender[0],
        "sender_name": sender[1],
        "receiver": receiver[0],
        "receiver_name": receiver_name or receiver[1],
        "amount": amount,
        "currency": "XOF",
        "channel": channel or rng.choice(CHANNELS),
        "country_from": "SN",
        "country_to": country_to or rng.choice(DESTINATIONS),
    }


class Simulator:
    def __init__(self, producer: AIOKafkaProducer) -> None:
        self.producer = producer
        self.stats = Counter()

    async def send(self, tx: dict, label: str = "normales") -> None:
        await self.producer.send(TOPIC, value=tx, key=tx.get("sender") or "inconnu")
        self.stats[label] += 1

    async def send_later(self, tx: dict, delay: float, label: str) -> None:
        await asyncio.sleep(delay)
        await self.send(tx, label)

    async def emit(self, tx: dict) -> None:
        """Envoi avec les défauts d'un flux réel (désordre, doublon)."""
        if rng.random() < DISORDER_RATIO:
            asyncio.create_task(self.send_later(tx, rng.uniform(0.5, 4.0), "desordre"))
        else:
            await self.send(tx)
        if rng.random() < DUP_RATIO:
            asyncio.create_task(self.send_later(dict(tx), rng.uniform(0.1, 3.0), "doublons"))

    # --- défauts ponctuels ---
    async def late_event(self):
        await self.send(make_tx(event_ms=now_ms() - rng.randrange(30_000, 120_000)), "en_retard")

    async def invalid_event(self):
        tx = make_tx()
        kind = rng.choice(["montant_absent", "montant_negatif", "devise"])
        if kind == "montant_absent":
            tx.pop("amount")
        elif kind == "montant_negatif":
            tx["amount"] = -tx["amount"]
        else:
            tx["currency"] = "EUR"
        await self.send(tx, "invalides")

    # --- scénarios suspects ---
    async def montant_eleve(self):
        await self.emit(make_tx(amount=rng.randrange(6_000_000, 25_000_000, 1000), channel="VIREMENT"))

    async def fractionnement(self):
        sender = rng.choice(ACCOUNTS)
        for _ in range(4):
            await self.emit(make_tx(sender=sender, amount=rng.randrange(900_000, 999_999, 5)))
            await asyncio.sleep(rng.uniform(1, 3))

    async def rafale(self):
        sender = rng.choice(ACCOUNTS)
        for _ in range(10):
            await self.emit(make_tx(sender=sender, amount=rng.randrange(5_000, 40_000, 5), channel="MOBILE_MONEY"))
            await asyncio.sleep(rng.uniform(0.2, 0.6))

    async def pays_a_risque(self):
        await self.emit(make_tx(country_to=rng.choice(HIGH_RISK), channel="VIREMENT",
                                amount=rng.randrange(200_000, 2_000_000, 5)))

    async def liste_sanctions(self):
        await self.emit(make_tx(receiver_name=rng.choice(SANCTIONED), channel="VIREMENT",
                                amount=rng.randrange(100_000, 3_000_000, 5)))

    async def test_puis_gros(self):
        sender = rng.choice(ACCOUNTS)
        await self.emit(make_tx(sender=sender, amount=rng.randrange(100, 900, 5), channel="CARTE"))
        await asyncio.sleep(rng.uniform(5, 40))
        await self.emit(make_tx(sender=sender, amount=rng.randrange(2_000_000, 4_000_000, 5), channel="CARTE"))

    # --- boucles ---
    async def normal_flow(self):
        while True:
            await self.emit(make_tx())
            if rng.random() < LATE_RATIO:
                await self.late_event()
            if rng.random() < INVALID_RATIO:
                await self.invalid_event()
            await asyncio.sleep(rng.expovariate(RATE))

    async def scenarios(self):
        catalogue = [self.montant_eleve, self.fractionnement, self.rafale, self.pays_a_risque,
                     self.liste_sanctions, self.test_puis_gros]
        while True:
            await asyncio.sleep(SCENARIO_EVERY)
            scenario = rng.choice(catalogue)
            log.info("Scénario suspect injecté : %s", scenario.__name__)
            asyncio.create_task(scenario())

    async def report(self):
        while True:
            await asyncio.sleep(15)
            log.info("Publiées : %s", dict(self.stats))


async def publish_profiles() -> None:
    """Référentiel clients dans Redis : 'compte:<id>' → kyc, plafond."""
    r = aioredis.Redis(host=REDIS_HOST, decode_responses=True)
    while True:
        try:
            await r.ping()
            break
        except Exception as exc:  # noqa: BLE001
            log.warning("Redis indisponible (%s), nouvel essai dans 2 s", exc)
            await asyncio.sleep(2)
    levels, limits, weights = zip(*KYC)
    async with r.pipeline(transaction=False) as p:
        for acc, _ in ACCOUNTS:
            i = rng.choices(range(len(KYC)), weights=weights)[0]
            p.hset(f"compte:{acc}", mapping={"kyc": levels[i], "plafond": limits[i]})
        await p.execute()
    await r.aclose()
    log.info("%d profils clients publiés dans Redis", len(ACCOUNTS))


async def main() -> None:
    await publish_profiles()
    while True:
        producer = AIOKafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode(),
            key_serializer=lambda k: k.encode(),
            acks="all",
            enable_idempotence=True,
            linger_ms=20,
        )
        try:
            await producer.start()
            break
        except KafkaConnectionError as exc:
            log.warning("Kafka indisponible (%s), nouvel essai dans 2 s", exc)
            await producer.stop()
            await asyncio.sleep(2)

    log.info("Connecté à %s : %.0f opérations/s, un scénario toutes les %.0f s", BOOTSTRAP, RATE, SCENARIO_EVERY)
    sim = Simulator(producer)
    try:
        await asyncio.gather(sim.normal_flow(), sim.scenarios(), sim.report())
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
