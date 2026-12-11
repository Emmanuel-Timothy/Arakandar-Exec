"""Generic feed: one asyncio task per feed, reconnect with capped exponential backoff + jitter,
silence detection and health tracking. Subclasses implement one connection in `_session`."""
from __future__ import annotations

import asyncio
import logging
import random
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal

from fluyt.feeds.config import ReconnectConfig
from fluyt.feeds.events import EventCallback, FeedEvent, FeedEventKind, safe_emitter

log = logging.getLogger(__name__)

QuoteCallback = Callable[[str, str, Decimal, Decimal, float], None]  # venue, venue_symbol, bid, ask, ts


class Reconnect(Exception):
    """Raised inside a session to end it and reconnect (silence, server shutdown, max age)."""


@dataclass(slots=True)
class FeedHealth:
    connected: bool = False
    last_msg_ts: float | None = None
    reconnects: int = 0
    messages: int = 0
    bad_messages: int = 0
    last_error: str = ""
    symbols: dict[str, float | None] = field(default_factory=dict)  # internal symbol -> last tick ts


def backoff_delay(attempt: int, cfg: ReconnectConfig, rnd: Callable[[], float] = random.random) -> float:
    base = min(cfg.backoff_max_s, cfg.backoff_base_s * 2 ** max(attempt - 1, 0))
    return max(0.0, base * (1 + cfg.jitter * (2 * rnd() - 1)))


class Feed(ABC):
    venue: str = ""

    def __init__(self, name: str, on_quote: QuoteCallback, reconnect: ReconnectConfig,
                 on_event: EventCallback | None = None, clock: Callable[[], float] = time.time) -> None:
        self.name = name
        self._on_quote = on_quote
        self._rc = reconnect
        self._emit = safe_emitter(on_event)
        self._clock = clock
        self.health = FeedHealth()
        self._stop = asyncio.Event()

    def event(self, kind: FeedEventKind, detail: str = "", symbol: str | None = None) -> None:
        self._emit(FeedEvent(self._clock(), self.name, kind, symbol, detail))

    def stop(self) -> None:
        self._stop.set()

    def _connected(self) -> None:
        self.health.connected = True
        self.health.last_msg_ts = self._clock()
        self.event(FeedEventKind.CONNECTED)

    def _message(self) -> None:
        self.health.messages += 1
        self.health.last_msg_ts = self._clock()

    def _quote(self, venue_symbol: str, bid: Decimal, ask: Decimal, ts: float) -> None:
        self._on_quote(self.venue, venue_symbol, bid, ask, ts)

    @abstractmethod
    async def _session(self) -> None:
        """Run one connection until it ends. Call _connected() once subscribed, _message() per message.
        Return or raise to reconnect; raise Reconnect for an expected reconnect."""

    async def run(self) -> None:
        attempt = 0
        while not self._stop.is_set():
            started = self._clock()
            reason = "session ended"
            try:
                await self._session()
            except asyncio.CancelledError:
                raise
            except Reconnect as e:
                reason = str(e) or "reconnect requested"
            except Exception as e:  # noqa: BLE001 - a feed never dies; it reconnects
                reason = f"{type(e).__name__}: {e}"
                self.health.last_error = reason
                self.event(FeedEventKind.ERROR, reason)
            finally:
                if self.health.connected:
                    self.health.connected = False
                    self.event(FeedEventKind.DISCONNECTED, reason)
            if self._stop.is_set():
                break
            attempt = 1 if self._clock() - started >= self._rc.healthy_after_s else attempt + 1
            delay = backoff_delay(attempt, self._rc)
            self.health.reconnects += 1
            self.event(FeedEventKind.RECONNECTING, f"attempt {attempt} in {delay:.2f}s ({reason})")
            try:
                await asyncio.wait_for(self._stop.wait(), delay)
            except TimeoutError:
                pass
