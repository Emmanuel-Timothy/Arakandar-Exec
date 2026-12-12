"""PriceBook: validates venue quotes, converts them to base currency, publishes to the risk gate,
the executor (PriceSource.latest) and strategy subscribers. Runs on the event loop; never blocks."""
from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from fluyt.execution.protocols import Quote
from fluyt.feeds.config import FeedsConfig
from fluyt.feeds.events import EventCallback, FeedEvent, FeedEventKind, safe_emitter
from fluyt.feeds.fx import FxRates
from fluyt.instruments import Instrument


class PriceSink(Protocol):
    """fluyt.risk.RiskGate satisfies this. price is in account base currency."""

    def update_price(self, symbol: str, price: Decimal, ts: float,
                     quote_price: Decimal | None = None) -> None: ...


@dataclass(frozen=True, slots=True)
class Tick:
    """One published top-of-book, all prices in account base currency."""

    symbol: str  # internal symbol
    price: Decimal  # mid
    bid: Decimal
    ask: Decimal
    ts: float  # epoch secs; local receive time when the venue sends no event time


def quote_problem(bid: Decimal, ask: Decimal, max_spread_pct: Decimal) -> str:
    if not (bid.is_finite() and ask.is_finite()) or bid <= 0 or ask <= 0:
        return "non-positive or non-finite bid/ask"
    if ask < bid:
        return "crossed book"
    if (ask - bid) / ((ask + bid) / 2) * 100 > max_spread_pct:
        return "spread too wide"
    return ""


class PriceBook:
    def __init__(self, instruments: dict[str, Instrument], fx: FxRates, cfg: FeedsConfig,
                 gate: PriceSink | None = None, on_event: EventCallback | None = None,
                 clock: Callable[[], float] = time.time) -> None:
        self.cfg = cfg
        self.fx = fx
        self._gate = gate
        self._emit = safe_emitter(on_event)
        self._clock = clock
        self.instruments = dict(instruments)
        self._route: dict[tuple[str, str], list[str]] = {}
        for sym, ins in self.instruments.items():
            self._route.setdefault((ins.venue, ins.venue_symbol), []).append(sym)
        self._quotes: dict[str, Quote] = {}
        self._created = clock()
        self._fx_down: set[str] = set()
        self._jumps: dict[str, int] = {}
        self._subs: list[asyncio.Queue[Tick]] = []
        self.rejected = 0  # invalid quotes skipped

    # ---- consumers ----

    def latest(self, symbol: str) -> Quote | None:
        """PriceSource for the executor / PaperBroker."""
        return self._quotes.get(symbol)

    def subscribe(self, maxsize: int | None = None) -> asyncio.Queue[Tick]:
        """Tick stream for strategies. Never blocks the feed: when full, the oldest tick is dropped."""
        q: asyncio.Queue[Tick] = asyncio.Queue(maxsize or self.cfg.subscriber_queue_size)
        self._subs.append(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[Tick]) -> None:
        if q in self._subs:
            self._subs.remove(q)

    def venue_symbols(self, venue: str) -> set[str]:
        out = {vs for (v, vs) in self._route if v == venue}
        out |= {vs for (v, vs) in self.fx.refs if v == venue}
        return out

    # ---- input ----

    def on_quote(self, venue: str, venue_symbol: str, bid: Decimal, ask: Decimal, ts: float) -> None:
        key = (venue, venue_symbol)
        ccy = self.fx.refs.get(key)
        syms = self._route.get(key, [])
        if ccy is None and not syms:
            return
        problem = quote_problem(bid, ask, self.cfg.max_spread_pct)
        if problem:
            self.rejected += 1
            return
        if ccy is not None:
            self.fx.on_reference(ccy, (bid + ask) / 2, ts)
        for sym in syms:
            self._publish(sym, self.instruments[sym].quote_ccy, bid, ask, ts)

    def _publish(self, sym: str, ccy: str, bid: Decimal, ask: Decimal, ts: float) -> None:
        rate, why = self.fx.check(ccy, self._clock())
        if rate is None:
            if (not self.fx.has_reference(ccy) and ccy in self.fx.cfg
                    and self._clock() - self._created < self.cfg.silent_after_s):
                return  # startup: a cross (AUD/JPY) can arrive before its reference (USD/JPY)
            if ccy not in self._fx_down:
                self._fx_down.add(ccy)
                self._emit(FeedEvent(self._clock(), "fx", FeedEventKind.FX_UNAVAILABLE, ccy, why))
            return
        if ccy in self._fx_down:
            self._fx_down.discard(ccy)
            self._emit(FeedEvent(self._clock(), "fx", FeedEventKind.FX_RECOVERED, ccy, f"rate {rate}"))
        qmid = (bid + ask) / 2  # quote currency
        bid, ask = bid * rate, ask * rate
        mid = (bid + ask) / 2
        prev = self._quotes.get(sym)
        if prev is not None:
            if ts < prev.ts:
                return  # out of order
            jump = abs(mid - prev.price) / prev.price * 100
            if jump > self.cfg.max_jump_pct:
                n = self._jumps.get(sym, 0) + 1
                self._jumps[sym] = n
                if n == 1:
                    self._emit(FeedEvent(self._clock(), "book", FeedEventKind.ERROR, sym,
                                         f"price jump {jump:.2f}% held for confirmation: {prev.price} -> {mid}"))
                if n < self.cfg.jump_confirm_ticks:
                    return
        self._jumps.pop(sym, None)
        self._quotes[sym] = Quote(mid, ts, qmid)
        if self._gate is not None:
            try:
                self._gate.update_price(sym, mid, ts, qmid)
            except Exception as e:  # noqa: BLE001
                self._emit(FeedEvent(self._clock(), "book", FeedEventKind.ERROR, sym, f"gate.update_price: {e!r}"))
        tick = Tick(sym, mid, bid, ask, ts)
        for q in self._subs:
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            q.put_nowait(tick)
