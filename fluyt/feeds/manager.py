"""FeedManager: builds feeds from config, runs one task per feed plus a staleness watchdog."""
from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Callable
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from fluyt.feeds.base import Feed, FeedHealth
from fluyt.feeds.binance import BinanceFeed
from fluyt.feeds.book import PriceBook, PriceSink
from fluyt.feeds.events import EventCallback, FeedEvent, FeedEventKind, safe_emitter
from fluyt.feeds.fx import FxRates

if TYPE_CHECKING:
    from fluyt.config import AppConfig

SUPPORTED_VENUES = {"binance"}


class FeedManager:
    def __init__(self, app: AppConfig, gate: PriceSink | None, on_event: EventCallback | None = None,
                 clock: Callable[[], float] = time.time, connect: Callable[..., Any] | None = None) -> None:
        self.cfg = app.feeds
        self._clock = clock
        self._emit = safe_emitter(on_event)
        self.fx = FxRates(app.base_currency, app.feeds.fx, clock)
        self.book = PriceBook(app.instruments, self.fx, app.feeds, gate, on_event, clock)
        venues = {i.venue for i in app.instruments.values()} | {v for v, _ in self.fx.refs}
        if bad := venues - SUPPORTED_VENUES:
            raise ValueError(f"no feed implemented for venues: {sorted(bad)}")
        self.feeds: dict[str, Feed] = {}
        if "binance" in venues:
            kw = {"connect": connect} if connect is not None else {}
            self.feeds["binance"] = BinanceFeed(
                self.book.venue_symbols("binance"), app.feeds.binance, app.feeds.silent_after_s,
                self.book.on_quote, app.feeds.reconnect, on_event, clock, **kw)
        self._tasks: list[asyncio.Task[None]] = []
        self._stale: set[str] = set()
        self._started_at: float | None = None

    def start(self) -> None:
        if self._tasks:
            return
        self._started_at = self._clock()
        self._tasks = [asyncio.create_task(f.run(), name=f"feed-{n}") for n, f in self.feeds.items()]
        self._tasks.append(asyncio.create_task(self._watchdog(), name="feed-watchdog"))

    async def stop(self) -> None:
        for f in self.feeds.values():
            f.stop()
        for t in self._tasks:
            t.cancel()
        for t in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await t
        self._tasks = []

    def health(self) -> dict[str, FeedHealth]:
        out: dict[str, FeedHealth] = {}
        for name, f in self.feeds.items():
            syms: dict[str, float | None] = {}
            for s, ins in self.book.instruments.items():
                if ins.venue == f.venue:
                    q = self.book.latest(s)
                    syms[s] = q.ts if q else None
            out[name] = replace(f.health, symbols=syms)
        return out

    def check_stale(self) -> None:
        """One watchdog pass: emit symbol_stale / symbol_recovered on transitions."""
        now = self._clock()
        start = self._started_at if self._started_at is not None else now
        for sym, ins in self.book.instruments.items():
            q = self.book.latest(sym)
            age = now - (q.ts if q else start)
            if age > self.cfg.stale_after_s:
                if sym not in self._stale:
                    self._stale.add(sym)
                    what = f"no tick for {age:.1f}s" if q else f"no tick since start ({age:.1f}s)"
                    self._emit(FeedEvent(now, ins.venue, FeedEventKind.SYMBOL_STALE, sym, what))
            elif sym in self._stale:
                self._stale.discard(sym)
                self._emit(FeedEvent(now, ins.venue, FeedEventKind.SYMBOL_RECOVERED, sym, f"tick age {age:.1f}s"))

    @property
    def stale_symbols(self) -> set[str]:
        return set(self._stale)

    async def _watchdog(self) -> None:
        while True:
            self.check_stale()
            await asyncio.sleep(self.cfg.watchdog_interval_s)
