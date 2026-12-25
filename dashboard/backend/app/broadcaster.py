"""Diffusion en mémoire des messages vers les clients WebSocket connectés.

Chaque client a sa propre file bornée. Un client trop lent (file pleine) est déconnecté
au lieu de ralentir les autres ou de faire grossir la mémoire : il se reconnecte et
rattrape les événements manqués via ?since=.
"""
from __future__ import annotations

import asyncio

CLOSE = None  # message sentinelle : demande au handler WebSocket de fermer la connexion


class Subscriber:
    def __init__(self, maxsize: int) -> None:
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=maxsize)
        self.close_reason: str | None = None


class Broadcaster:
    def __init__(self, maxsize: int = 10_000) -> None:
        self._subscribers: set[Subscriber] = set()
        self._maxsize = maxsize

    @property
    def count(self) -> int:
        return len(self._subscribers)

    def subscribe(self) -> Subscriber:
        sub = Subscriber(self._maxsize)
        self._subscribers.add(sub)
        return sub

    def unsubscribe(self, sub: Subscriber) -> None:
        self._subscribers.discard(sub)

    def publish(self, message: dict) -> None:
        for sub in list(self._subscribers):
            try:
                sub.queue.put_nowait(message)
            except asyncio.QueueFull:
                self._drop(sub, "Client trop lent")

    def disconnect_all(self, reason: str) -> int:
        subs = list(self._subscribers)
        for sub in subs:
            self._drop(sub, reason)
        return len(subs)

    def _drop(self, sub: Subscriber, reason: str) -> None:
        sub.close_reason = reason
        self._subscribers.discard(sub)
        try:
            sub.queue.put_nowait(CLOSE)
        except asyncio.QueueFull:
            pass  # la file n'est pas vide : le handler verra close_reason au prochain message
