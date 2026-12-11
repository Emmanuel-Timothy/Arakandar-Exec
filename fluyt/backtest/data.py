"""Historical klines: local CSV cache (one file per venue/symbol/interval/UTC day) and loading
into Bars in account base currency."""
from __future__ import annotations

import csv
import os
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import TYPE_CHECKING

from fluyt.strategy.base import Bar

if TYPE_CHECKING:
    from fluyt.config import AppConfig

INTERVALS: dict[str, int] = {
    "1s": 1, "1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200,
    "4h": 14400, "6h": 21600, "8h": 28800, "12h": 43200, "1d": 86400,
}
_COLS = ("open_ms", "open", "high", "low", "close", "volume")
DAY_MS = 86_400_000


class DataError(Exception):
    """Missing, corrupt or inconsistent historical data. Never silently papered over."""


@dataclass(frozen=True, slots=True)
class Kline:
    open_ms: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal


def interval_s(interval: str) -> int:
    try:
        return INTERVALS[interval]
    except KeyError:
        raise ValueError(f"unsupported interval {interval!r}; one of {sorted(INTERVALS)}") from None


def parse_kline(row: list[str] | tuple[str, ...]) -> Kline:
    """Binance REST/CSV row: [open_ms, open, high, low, close, volume, ...]. Validates OHLC."""
    try:
        k = Kline(int(row[0]), *(Decimal(str(x)) for x in row[1:6]))
    except (IndexError, ValueError, InvalidOperation) as e:
        raise DataError(f"bad kline row {row!r}: {e}") from e
    vals = (k.open, k.high, k.low, k.close)
    if not all(v.is_finite() and v > 0 for v in vals) or not (k.volume.is_finite() and k.volume >= 0):
        raise DataError(f"non-positive/non-finite kline {row!r}")
    if not (k.low <= min(k.open, k.close) and k.high >= max(k.open, k.close)):
        raise DataError(f"inconsistent OHLC {row!r}")
    return k


def days(start: date, end: date) -> Iterator[date]:
    """start..end inclusive."""
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def day_start_ms(d: date) -> int:
    return int(datetime(d.year, d.month, d.day, tzinfo=UTC).timestamp() * 1000)


class KlineCache:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def path(self, venue: str, venue_symbol: str, interval: str, d: date) -> Path:
        return self.root / venue / venue_symbol / interval / f"{d.isoformat()}.csv"

    def has(self, venue: str, venue_symbol: str, interval: str, d: date) -> bool:
        return self.path(venue, venue_symbol, interval, d).exists()

    def write_day(self, venue: str, venue_symbol: str, interval: str, d: date, rows: list[Kline]) -> Path:
        lo, hi = day_start_ms(d), day_start_ms(d) + DAY_MS
        if any(not lo <= k.open_ms < hi for k in rows):
            raise DataError(f"{venue_symbol} {d}: kline outside the day")
        p = self.path(venue, venue_symbol, interval, d)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        with tmp.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(_COLS)
            for k in sorted(rows, key=lambda k: k.open_ms):
                w.writerow((k.open_ms, k.open, k.high, k.low, k.close, k.volume))
        os.replace(tmp, p)  # atomic: a crash never leaves a half-written day in the cache
        return p

    def read_day(self, venue: str, venue_symbol: str, interval: str, d: date) -> list[Kline] | None:
        p = self.path(venue, venue_symbol, interval, d)
        if not p.exists():
            return None
        with p.open(newline="") as f:
            r = csv.reader(f)
            if tuple(next(r, ())) != _COLS:
                raise DataError(f"{p}: bad header")
            return [parse_kline(row) for row in r]


@dataclass(frozen=True, slots=True)
class LoadReport:
    bars: dict[str, list[Bar]]
    gaps: dict[str, int]  # symbol -> missing intervals inside the range (venue outages, listing)


def fx_rate(app: AppConfig, ccy: str) -> Decimal:
    """Historical quote->base rate: base=1, backtest.fx_rates, feeds.fx fixed_rate, else fail."""
    if ccy == app.base_currency:
        return Decimal(1)
    if ccy in app.backtest.fx_rates:
        return app.backtest.fx_rates[ccy]
    f = app.feeds.fx.get(ccy)
    if f is not None and f.fixed_rate is not None:
        return f.fixed_rate
    raise DataError(f"no historical {ccy}->{app.base_currency} rate: set backtest.fx_rates.{ccy}")


def load_bars(app: AppConfig, symbols: list[str], interval: str, start: date, end: date,
              cache: KlineCache | None = None) -> LoadReport:
    """Bars for [start 00:00, end 24:00) UTC, prices converted to base currency. Every day must be
    cached (DataError lists the missing ones). Bars are sorted, unique and OHLC-validated."""
    step = interval_s(interval)
    cache = cache or KlineCache(app.backtest.data_dir)
    out: dict[str, list[Bar]] = {}
    gaps: dict[str, int] = {}
    missing: list[str] = []
    for sym in symbols:
        ins = app.instruments.get(sym)
        if ins is None:
            raise DataError(f"{sym} not in instruments")
        rate = fx_rate(app, ins.quote_ccy)
        bars: list[Bar] = []
        for d in days(start, end):
            rows = cache.read_day(ins.venue, ins.venue_symbol, interval, d)
            if rows is None:
                missing.append(f"{sym}/{ins.venue_symbol} {interval} {d}")
                continue
            for k in rows:
                s = k.open_ms / 1000
                bars.append(Bar(sym, s, s + step, k.open * rate, k.high * rate, k.low * rate,
                                k.close * rate, k.volume))
        for a, b in zip(bars, bars[1:]):
            if b.start_ts <= a.start_ts:
                raise DataError(f"{sym}: unsorted or duplicate bar at {b.start_ts}")
        if bars:
            expected = round((bars[-1].start_ts - bars[0].start_ts) / step) + 1
            gaps[sym] = expected - len(bars)
        out[sym] = bars
    if missing:
        raise DataError("not cached (run `python -m fluyt.backtest download`): "
                        + ", ".join(missing[:10]) + (f" ... (+{len(missing) - 10})" if len(missing) > 10 else ""))
    return LoadReport(out, gaps)
