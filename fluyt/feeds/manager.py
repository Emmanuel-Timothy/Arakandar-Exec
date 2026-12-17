"""FeedManager: builds feeds from config, runs one task per feed plus a staleness watchdog."""
from __future__ import annotations

import asyncio
import contextlib
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from fluyt.feeds.base import Feed, FeedHealth
from fluyt.feeds.binance import BinanceFeed, BinanceFuturesFeed
from fluyt.feeds.book import PriceBook, PriceSink
from fluyt.feeds.events import EventCallback, FeedEvent, FeedEventKind, safe_emitter
from fluyt.feeds.fx import FxRates
from fluyt.feeds.mt5 import Mt5Feed
from fluyt.feeds.oanda import OandaFeed
from fluyt.feeds.replay import ReplayFeed, load_replay
from fluyt.markets import is_open
from fluyt.mt5 import Mt5Session
from fluyt.mt5 import credentials as mt5_credentials
from fluyt.oanda import credentials

if TYPE_CHECKING:
    from fluyt.config import AppConfig

SUPPORTED_VENUES = {"binance", "binance_futures", "oanda", "mt5"}


class FeedManager:
    def __init__(self, app: AppConfig, gate: PriceSink | None, on_event: EventCallback | None = None,
                 clock: Callable[[], float] = time.time, connect: Callable[..., Any] | None = None,
                 env: Mapping[str, str] | None = None, oanda_transport: Any = None,
                 mt5_module: Any = None) -> None:
        self.cfg = app.feeds
        self._clock = clock
        self._emit = safe_emitter(on_event)
        self.fx = FxRates(app.base_currency, app.feeds.fx, clock)
        self.book = PriceBook(app.instruments, self.fx, app.feeds, gate, on_event, clock)
        venues = {i.venue for i in app.instruments.values()} | {v for v, _ in self.fx.refs}
        if bad := venues - SUPPORTED_VENUES:
            raise ValueError(f"no feed implemented for venues: {sorted(bad)}")
        self.feeds: dict[str, Feed] = {}
        # One MT5 terminal connection per process, shared with the MT5 broker adapter.
        self.mt5_session: Mt5Session | None = None
        if app.feeds.replay is not None:  # no network: every venue's quotes come from the file
            rp = app.feeds.replay
            steps = load_replay(rp.path, app.instruments)
            if extra := set(steps) - venues:
                raise ValueError(f"replay file has venues with no instruments: {sorted(extra)}")
            for v in sorted(venues):
                self.feeds[v] = ReplayFeed(v, steps.get(v, []), rp, self.book.on_quote,
                                           app.feeds.reconnect, on_event, clock)
            venues = set()
        if "binance" in venues:
            kw = {"connect": connect} if connect is not None else {}
            self.feeds["binance"] = BinanceFeed(
                self.book.venue_symbols("binance"), app.feeds.binance, app.feeds.silent_after_s,
                self.book.on_quote, app.feeds.reconnect, on_event, clock, **kw)
        if "binance_futures" in venues:
            kw = {"connect": connect} if connect is not None else {}
            self.feeds["binance_futures"] = BinanceFuturesFeed(
                self.book.venue_symbols("binance_futures"), app.feeds.binance_futures,
                app.feeds.silent_after_s, self.book.on_quote, app.feeds.reconnect, on_event, clock, **kw)
        if "oanda" in venues:  # practice unless live; RuntimeError names missing env vars
            creds = credentials(os.environ if env is None else env, live=app.is_live)
            self.feeds["oanda"] = OandaFeed(
                self.book.venue_symbols("oanda"), app.feeds.oanda, app.feeds.silent_after_s, creds,
                self.book.on_quote, app.feeds.reconnect, on_event, clock, transport=oanda_transport)
        if "mt5" in venues:  # demo unless live; the session refuses a mismatched account
            self.mt5_session = Mt5Session(
                mt5_credentials(os.environ if env is None else env, live=app.is_live), module=mt5_module,
                connect_timeout_ms=app.mt5.connect_timeout_ms if app.mt5 else 10_000)
            self.feeds["mt5"] = Mt5Feed(self.book.venue_symbols("mt5"), app.feeds.mt5, self.mt5_session,
                                        self.book.on_quote, app.feeds.reconnect, on_event, clock)
        self._tasks: list[asyncio.Task[None]] = []
        self._stale: set[str] = set()
        self._closed: set[str] = set()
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
        if self.mt5_session is not None:  # owner of the shared terminal session (also the broker's)
            await self.mt5_session.close()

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
        """One watchdog pass: emit symbol_stale / symbol_recovered on transitions, and
        market_closed / market_open for instruments with trading hours (no stale while closed)."""
        now = self._clock()
        start = self._started_at if self._started_at is not None else now
        for sym, ins in self.book.instruments.items():
            if not is_open(ins.hours, now, self.cfg.market_open_grace_s):
                if sym not in self._closed:
                    self._closed.add(sym)
                    self._stale.discard(sym)
                    self._emit(FeedEvent(now, ins.venue, FeedEventKind.MARKET_CLOSED, sym,
                                         f"{ins.hours} session closed"))
                continue
            if sym in self._closed:
                self._closed.discard(sym)
                self._emit(FeedEvent(now, ins.venue, FeedEventKind.MARKET_OPEN, sym,
                                     f"{ins.hours} session open"))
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
