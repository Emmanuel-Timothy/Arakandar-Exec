"""MetaTrader 5 price feed: polls the local terminal through the shared Mt5Session (one worker
thread, never the event loop). Demo unless the config is live (the session checks the account).

Each poll reads, in ONE terminal call, whether the terminal is connected to the trade server and
the latest tick of every symbol. Tick ts = local receive time (like the other feeds; MT5 tick
times are broker SERVER time, not UTC). A changed tick is published; an unchanged one is
re-published with the receive time until restamp_max_age_s after it last changed. While the
terminal reports no trade-server connection nothing is published (prices age out -> the risk gate
rejects orders) and the session is reconnected.
"""
from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Iterable
from decimal import Decimal, InvalidOperation
from typing import Any

from fluyt.feeds.base import Feed, QuoteCallback, Reconnect
from fluyt.feeds.config import Mt5FeedConfig, ReconnectConfig
from fluyt.feeds.events import EventCallback, FeedEventKind
from fluyt.mt5 import Mt5AccountError, Mt5Error, Mt5Session


class Mt5Feed(Feed):
    venue = "mt5"

    def __init__(self, venue_symbols: Iterable[str], cfg: Mt5FeedConfig, session: Mt5Session,
                 on_quote: QuoteCallback, reconnect: ReconnectConfig,
                 on_event: EventCallback | None = None, clock: Callable[[], float] = time.time) -> None:
        super().__init__("mt5", on_quote, reconnect, on_event, clock)
        self.symbols = sorted(set(venue_symbols))
        if not self.symbols:
            raise ValueError("Mt5Feed needs at least one symbol")
        self.cfg, self._s = cfg, session
        self._last: dict[str, tuple[int, Decimal, Decimal, float]] = {}  # time_msc, bid, ask, changed
        self._bad_this_session = 0

    def __repr__(self) -> str:
        return f"Mt5Feed(live={self._s.is_live}, symbols={self.symbols})"

    async def _session(self) -> None:
        self._bad_this_session = 0
        self._last.clear()
        syms = self.symbols

        def subscribe(mod: Any) -> list[str]:
            return [s for s in syms if not mod.symbol_select(s, True)]

        try:
            missing = await self._s.run(subscribe, self.cfg.call_timeout_s * 4)
        except Mt5AccountError as e:
            self.event(FeedEventKind.ERROR, f"MT5 account refused: {e}")
            raise
        if missing:
            raise RuntimeError(f"MT5 symbols not available: {missing}")
        self._connected()

        def poll(mod: Any) -> tuple[bool, dict[str, Any]]:
            t = mod.terminal_info()
            if t is None or not t.connected:
                return False, {}
            return True, {s: mod.symbol_info_tick(s) for s in syms}

        while not self._stop.is_set():
            try:
                ok, ticks = await self._s.run(poll, self.cfg.call_timeout_s)
            except Mt5Error as e:
                self._s.reset()
                raise Reconnect(f"MT5 poll failed: {type(e).__name__}: {e}") from None
            if not ok:
                self._s.reset()
                raise Reconnect("MT5 terminal not connected to the trade server")
            self._message()
            self.handle(ticks)
            try:
                await asyncio.wait_for(self._stop.wait(), self.cfg.poll_interval_s)
            except TimeoutError:
                pass

    def handle(self, ticks: dict[str, Any]) -> None:
        now = self._clock()
        for sym, t in ticks.items():
            if t is None:
                continue
            try:
                tm, bid, ask = int(t.time_msc), Decimal(str(t.bid)), Decimal(str(t.ask))
            except (AttributeError, TypeError, ValueError, InvalidOperation):
                self._bad(f"unreadable tick for {sym}")
                continue
            if not (bid.is_finite() and ask.is_finite()) or bid <= 0 or ask <= 0:
                continue  # no quote (closed / no liquidity): publish nothing
            last = self._last.get(sym)
            if last is None or last[0] != tm or last[1] != bid or last[2] != ask:
                self._last[sym] = (tm, bid, ask, now)
                self._quote(sym, bid, ask, now)
            elif now - last[3] <= self.cfg.restamp_max_age_s:
                self._quote(sym, bid, ask, now)

    def _bad(self, why: str) -> None:
        self.health.bad_messages += 1
        self._bad_this_session += 1
        if self._bad_this_session == 1:
            self.event(FeedEventKind.ERROR, f"bad message: {why}")
