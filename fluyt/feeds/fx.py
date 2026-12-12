"""Quote-currency -> account-base-currency conversion. Sync, no I/O, fail closed (None)."""
from __future__ import annotations

import time
from collections.abc import Callable
from decimal import Decimal

from fluyt.feeds.config import FxRateConfig


class FxRates:
    def __init__(self, base_currency: str, rates: dict[str, FxRateConfig],
                 clock: Callable[[], float] = time.time) -> None:
        self.base = base_currency
        self.cfg = dict(rates)
        self._clock = clock
        self._live: dict[str, tuple[Decimal, float]] = {}  # ccy -> (mid of reference pair, ts)
        self.refs: dict[tuple[str, str], str] = {
            (c.venue, c.venue_symbol): ccy
            for ccy, c in self.cfg.items() if c.venue is not None and c.venue_symbol is not None
        }

    def on_reference(self, ccy: str, mid: Decimal, ts: float) -> None:
        prev = self._live.get(ccy)
        if prev is None or ts >= prev[1]:
            self._live[ccy] = (mid, ts)

    def check(self, ccy: str, now: float | None = None) -> tuple[Decimal | None, str]:
        """(rate, "") or (None, reason). rate = base-currency value of 1 unit of ccy."""
        if ccy == self.base:
            return Decimal(1), ""
        c = self.cfg.get(ccy)
        if c is None:
            return None, f"no fx rate configured for {ccy}"
        if c.fixed_rate is not None:
            return c.fixed_rate, ""
        live = self._live.get(ccy)
        if live is None:
            return None, f"no {ccy} reference price yet"
        mid, ts = live
        now = self._clock() if now is None else now
        if now - ts > c.max_age_s:
            return None, f"{ccy} reference price {now - ts:.1f}s old"
        if not mid.is_finite() or mid <= 0:
            return None, f"{ccy} reference price invalid"
        rate = 1 / mid if c.invert else mid
        dev = abs(rate - c.expected_rate) / c.expected_rate * 100
        if dev > c.max_deviation_pct:
            return None, f"{ccy} rate {rate:.6f} deviates {dev:.2f}% from {c.expected_rate}"
        return rate, ""

    def has_reference(self, ccy: str) -> bool:
        """A live reference price for ccy has arrived at least once."""
        return ccy in self._live

    def rate(self, ccy: str, now: float | None = None) -> Decimal | None:
        return self.check(ccy, now)[0]

    def to_base(self, ccy: str, amount: Decimal, now: float | None = None) -> Decimal | None:
        """Convert amount in ccy to base currency; None when no trustworthy rate (fail closed)."""
        r = self.rate(ccy, now)
        return None if r is None else amount * r
