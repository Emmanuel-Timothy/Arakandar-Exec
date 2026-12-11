"""Tick -> bar aggregation for live trading (backtests read bars from history)."""
from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal

from fluyt.strategy.base import ZERO, Bar


@dataclass(slots=True)
class _Open:
    start: float
    o: Decimal
    h: Decimal
    lo: Decimal
    c: Decimal


class BarBuilder:
    """Time-bucketed OHLC from tick prices (mid, base currency). Buckets align to epoch multiples of
    interval_s, like exchange klines. A bar closes on the first tick of a later bucket, or via
    flush(now) once its end has passed. Empty buckets produce no bar. Volume is 0 (top-of-book
    feeds carry no trade volume)."""

    def __init__(self, interval_s: float) -> None:
        if not interval_s > 0:
            raise ValueError("interval_s must be > 0")
        self.interval_s = float(interval_s)
        self._open: dict[str, _Open] = {}
        self._last_ts: dict[str, float] = {}

    def _bucket(self, ts: float) -> float:
        return math.floor(ts / self.interval_s) * self.interval_s

    def on_tick(self, symbol: str, price: Decimal, ts: float) -> list[Bar]:
        if not (price.is_finite() and price > 0) or ts < self._last_ts.get(symbol, -math.inf):
            return []  # invalid or out of order
        self._last_ts[symbol] = ts
        start = self._bucket(ts)
        cur = self._open.get(symbol)
        out: list[Bar] = []
        if cur is not None and start > cur.start:
            out.append(self._close(symbol, cur))
            cur = None
        if cur is None:
            self._open[symbol] = _Open(start, price, price, price, price)
        else:
            cur.h = max(cur.h, price)
            cur.lo = min(cur.lo, price)
            cur.c = price
        return out

    def flush(self, now: float) -> list[Bar]:
        """Close every open bar whose end time has passed (call periodically when ticks are sparse)."""
        out = []
        for sym, cur in list(self._open.items()):
            if now >= cur.start + self.interval_s:
                out.append(self._close(sym, cur))
                del self._open[sym]
        return out

    def _close(self, symbol: str, b: _Open) -> Bar:
        return Bar(symbol, b.start, b.start + self.interval_s, b.o, b.h, b.lo, b.c, ZERO)
