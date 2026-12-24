"""Daily FX history from the US Federal Reserve H.10 release (noon New York buying rates), as
republished by github.com/datasets/exchange-rates (data/daily.csv: Date,Country,Exchange rate, every
currency quoted as units per 1 USD, blank on US holidays). Used because the cloud sandbox cannot reach
OANDA, Dukascopy, Yahoo or Stooq; raw.githubusercontent.com is reachable.

What it is and is not:
- ONE price per business day (no open/high/low, no bid/ask): written as a 1d kline with
  open = high = low = close = the noon rate, volume 0. A strategy acting at the bar close therefore
  fills at the NEXT business day's noon rate (SimBroker fills at the next bar's open).
- Spread, financing (swap) and weekends are not in the data: costs come from backtest.slippage_bps.
- Crosses (AUD/JPY) are computed from the two USD rates of the same day.

Cache layout is the normal KlineCache (venue/venue_symbol/1d/<day>.csv). Every calendar day in the
range gets a file; days without a rate (weekends, US holidays) get an empty one, so load_bars sees a
complete range and simply has no bar for those days.
"""
from __future__ import annotations

import asyncio
import csv
import io
import logging
import os
import random
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx

from fluyt.backtest.data import DataError, Kline, KlineCache, day_start_ms, days

if TYPE_CHECKING:
    from fluyt.config import AppConfig

log = logging.getLogger(__name__)
FRED_URL = "https://raw.githubusercontent.com/datasets/exchange-rates/main/data/daily.csv"
INTERVAL = "1d"
_ONE = Decimal(1)


@dataclass(frozen=True, slots=True)
class PairSpec:
    """price = num / den, both in 'units per USD' (None = USD itself, i.e. 1)."""

    num: str | None
    den: str | None
    dp: int  # decimals kept (FX convention: 5 for USD-quoted, 3 for JPY-quoted)


# Country names as they appear in the dataset.
PAIRS: dict[str, PairSpec] = {
    "EURUSD": PairSpec(None, "Euro", 5),
    "GBPUSD": PairSpec(None, "United Kingdom", 5),
    "AUDUSD": PairSpec(None, "Australia", 5),
    "NZDUSD": PairSpec(None, "New Zealand", 5),
    "USDJPY": PairSpec("Japan", None, 3),
    "USDCAD": PairSpec("Canada", None, 5),
    "USDCHF": PairSpec("Switzerland", None, 5),
    "AUDJPY": PairSpec("Japan", "Australia", 3),
    "EURGBP": PairSpec("United Kingdom", "Euro", 5),
    "AUDNZD": PairSpec("New Zealand", "Australia", 5),
    "EURJPY": PairSpec("Japan", "Euro", 3),
    "GBPJPY": PairSpec("Japan", "United Kingdom", 3),
}


def parse_rates(text: str) -> dict[str, dict[date, Decimal]]:
    """country -> {day: units per USD}. Blank rates (holidays) are skipped; anything else malformed
    raises DataError."""
    r = csv.reader(io.StringIO(text))
    header = next(r, None)
    if header is None or [h.strip() for h in header[:3]] != ["Date", "Country", "Exchange rate"]:
        raise DataError(f"unexpected H.10 header: {header!r}")
    out: dict[str, dict[date, Decimal]] = {}
    for n, row in enumerate(r, start=2):
        if not row:
            continue
        if len(row) < 3:
            raise DataError(f"line {n}: {row!r}")
        if not row[2].strip():
            continue
        try:
            d, v = date.fromisoformat(row[0].strip()), Decimal(row[2].strip())
        except (ValueError, InvalidOperation) as e:
            raise DataError(f"line {n}: {row!r}: {e}") from None
        if not (v.is_finite() and v > 0):
            raise DataError(f"line {n}: non-positive rate {row!r}")
        series = out.setdefault(row[1].strip(), {})
        if d in series and series[d] != v:
            raise DataError(f"line {n}: conflicting duplicate {row!r}")
        series[d] = v
    return out


def pair_series(rates: Mapping[str, Mapping[date, Decimal]], symbol: str) -> dict[date, Decimal]:
    """Daily price of `symbol` (one of PAIRS), only on days where every leg has a rate."""
    spec = PAIRS.get(symbol)
    if spec is None:
        raise DataError(f"{symbol}: not derivable from H.10 data; one of {sorted(PAIRS)}")
    legs = [c for c in (spec.num, spec.den) if c is not None]
    for c in legs:
        if c not in rates:
            raise DataError(f"{symbol}: no {c!r} series in the H.10 file")
    common = set.intersection(*(set(rates[c]) for c in legs))
    q = Decimal(1).scaleb(-spec.dp)
    out: dict[date, Decimal] = {}
    for d in sorted(common):
        num = rates[spec.num][d] if spec.num else _ONE
        den = rates[spec.den][d] if spec.den else _ONE
        out[d] = (num / den).quantize(q, ROUND_HALF_EVEN)
    return out


def write_cache(cache: KlineCache, venue: str, venue_symbol: str, series: Mapping[date, Decimal],
                start: date, end: date, *, overwrite: bool = False) -> int:
    """One 1d kline per day with a price; an empty day file otherwise. Returns files written."""
    n = 0
    for d in days(start, end) if start <= end else ():
        if not overwrite and cache.has(venue, venue_symbol, INTERVAL, d):
            continue
        px = series.get(d)
        rows = [] if px is None else [Kline(day_start_ms(d), px, px, px, px, Decimal(0))]
        cache.write_day(venue, venue_symbol, INTERVAL, d, rows)
        n += 1
    return n


async def fetch_text(url: str, *, timeout_s: float = 30.0, retries: int = 5, backoff_base_s: float = 1.0,
                     backoff_max_s: float = 30.0, client: httpx.AsyncClient | None = None,
                     sleep: Callable[[float], Any] = asyncio.sleep) -> str:
    """GET with timeout and jittered exponential backoff on transport errors, 429 and 5xx."""
    own = client is None
    c = client or httpx.AsyncClient()
    try:
        attempt = 0
        while True:
            try:
                r = await c.get(url, timeout=timeout_s, follow_redirects=True)
                if r.status_code == 200:
                    return r.text
                if r.status_code != 429 and r.status_code < 500:
                    raise DataError(f"GET {url}: HTTP {r.status_code}")
                err = f"HTTP {r.status_code}"
            except httpx.TransportError as e:
                err = type(e).__name__
            if attempt >= retries:
                raise DataError(f"GET {url}: gave up after {attempt + 1} tries: {err}")
            delay = min(backoff_max_s, backoff_base_s * 2**attempt) * (0.5 + random.random() / 2)
            attempt += 1
            log.warning("H.10 download retry %d in %.1fs: %s", attempt, delay, err)
            await sleep(delay)
    finally:
        if own:
            await c.aclose()


@dataclass(frozen=True, slots=True)
class ImportSummary:
    source: str
    written: dict[str, int]  # symbol -> day files written
    first_last: dict[str, tuple[date, date] | None]  # symbol -> first/last day with a price in range


def raw_path(app: AppConfig) -> Path:
    return Path(app.backtest.data_dir) / "fred" / "h10_daily.csv"


async def import_h10(app: AppConfig, symbols: Iterable[str], start: date, end: date, *,
                     source: str | None = None, refresh: bool = False,
                     overwrite: bool = False) -> ImportSummary:
    """Load the H.10 file (local path, or download to <data_dir>/fred/h10_daily.csv once, reused
    unless refresh) and write 1d klines for `symbols` into the cache under each instrument's venue
    listing (so the same cache serves `python -m fluyt.backtest run`)."""
    if end < start:
        raise ValueError("end before start")
    syms = list(symbols)
    for s in syms:
        if s not in app.instruments:
            raise DataError(f"{s} not in instruments")
        if s not in PAIRS:
            raise DataError(f"{s}: not derivable from H.10 data; one of {sorted(PAIRS)}")
    if source and not source.startswith(("http://", "https://")):
        text, src = Path(source).read_text(), source
    else:
        p = raw_path(app)
        if refresh or source or not p.exists():
            url = source or FRED_URL
            text = await fetch_text(url, timeout_s=app.backtest.http_timeout_s,
                                    retries=app.backtest.http_retries)
            parse_rates(text)  # validate before caching
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_suffix(".tmp")
            tmp.write_text(text)
            os.replace(tmp, p)
        text, src = p.read_text(), str(p)
    rates = parse_rates(text)
    # Days after the file's last published day are left uncached (a later import fills them),
    # never written as empty "no trading" days.
    data_end = max((max(v) for v in rates.values() if v), default=start)
    end = min(end, data_end)
    cache = KlineCache(app.backtest.data_dir)
    written: dict[str, int] = {}
    span: dict[str, tuple[date, date] | None] = {}
    for s in syms:
        ins = app.instruments[s]
        series = {d: v for d, v in pair_series(rates, s).items() if start <= d <= end}
        span[s] = (min(series), max(series)) if series else None
        written[s] = write_cache(cache, ins.venue, ins.venue_symbol, series, start, end, overwrite=overwrite)
    return ImportSummary(src, written, span)
