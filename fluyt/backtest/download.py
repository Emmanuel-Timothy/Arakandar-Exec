"""Download Binance spot klines (public, no keys) or OANDA mid candles (fluyt.backtest.oanda, token
from env) into the local cache.
Every request: timeout, retry with jittered backoff on transport errors / 429 / 418 / 5xx."""
from __future__ import annotations

import asyncio
import logging
import os
import random
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

import httpx

from fluyt.backtest.data import DAY_MS, DataError, Kline, KlineCache, day_start_ms, days, interval_s, parse_kline
from fluyt.backtest.oanda import OandaCandleClient, token_from_env

if TYPE_CHECKING:
    from fluyt.config import AppConfig

log = logging.getLogger(__name__)
_LIMIT = 1000  # Binance max klines per request


class DownloadError(Exception):
    pass


class BinanceKlineClient:
    def __init__(self, client: httpx.AsyncClient, base_url: str, *, timeout_s: float = 10.0,
                 retries: int = 5, backoff_base_s: float = 0.5, backoff_max_s: float = 30.0,
                 sleep: Callable[[float], Any] = asyncio.sleep) -> None:
        self._c, self._url = client, base_url.rstrip("/")
        self._timeout, self._retries = timeout_s, retries
        self._base, self._max, self._sleep = backoff_base_s, backoff_max_s, sleep

    async def _get(self, params: dict[str, Any]) -> list[list[Any]]:
        attempt = 0
        while True:
            retry_after: float | None = None
            try:
                r = await self._c.get(f"{self._url}/api/v3/klines", params=params, timeout=self._timeout)
                if r.status_code == 200:
                    data = r.json()
                    if not isinstance(data, list):
                        raise DownloadError(f"unexpected response: {str(data)[:200]}")
                    return data
                if r.status_code in (418, 429) or r.status_code >= 500:
                    ra = r.headers.get("Retry-After")
                    retry_after = float(ra) if ra and ra.replace(".", "", 1).isdigit() else None
                    err = f"HTTP {r.status_code}"
                else:
                    raise DownloadError(f"HTTP {r.status_code}: {r.text[:200]}")
            except httpx.TransportError as e:
                err = repr(e)
            if attempt >= self._retries:
                raise DownloadError(f"klines {params.get('symbol')}: gave up after {attempt + 1} tries: {err}")
            delay = min(self._max, self._base * 2**attempt) * (0.5 + random.random() / 2)
            attempt += 1
            log.warning("klines retry %d in %.1fs: %s", attempt, max(delay, retry_after or 0), err)
            await self._sleep(max(delay, retry_after or 0))

    async def fetch(self, venue_symbol: str, interval: str, start_ms: int, end_ms: int) -> list[Kline]:
        """Klines with open time in [start_ms, end_ms)."""
        step_ms = interval_s(interval) * 1000
        out: list[Kline] = []
        cur = start_ms
        while cur < end_ms:
            rows = await self._get({"symbol": venue_symbol, "interval": interval, "startTime": cur,
                                    "endTime": end_ms - 1, "limit": _LIMIT})
            ks = [parse_kline(r) for r in rows]
            ks = [k for k in ks if start_ms <= k.open_ms < end_ms]
            if not ks:
                break
            out.extend(ks)
            nxt = ks[-1].open_ms + step_ms
            if nxt <= cur:
                raise DownloadError("pagination did not advance")
            cur = nxt
            if len(rows) < _LIMIT:
                break
        return out


@dataclass
class DownloadSummary:
    written: list[str] = field(default_factory=list)
    skipped_cached: int = 0
    skipped_incomplete_day: list[str] = field(default_factory=list)


async def download(app: AppConfig, symbols: list[str], interval: str, start: date, end: date, *,
                   cache: KlineCache | None = None, client: httpx.AsyncClient | None = None,
                   overwrite: bool = False, now: Callable[[], float] = time.time,
                   kline_client: BinanceKlineClient | None = None,
                   oanda_client: OandaCandleClient | None = None,
                   env: Mapping[str, str] | None = None) -> DownloadSummary:
    """Cache each UTC day in [start, end]. Days not yet finished are never cached (they would be
    incomplete forever). A finished day with fewer klines than expected (outage, listing day) is
    cached as-is; load_bars reports the gaps."""
    cache = cache or KlineCache(app.backtest.data_dir)
    cfg = app.backtest
    for sym in symbols:
        ins = app.instruments.get(sym)
        if ins is None:
            raise DataError(f"{sym} not in instruments")
        if ins.venue not in ("binance", "oanda"):
            raise DataError(f"{sym}: only binance and oanda downloads are supported, got {ins.venue}")
    venues = {app.instruments[s].venue for s in symbols}
    token = token_from_env(os.environ if env is None else env) \
        if "oanda" in venues and oanda_client is None else ""
    own = client is None
    http = client or httpx.AsyncClient()
    kc = kline_client or BinanceKlineClient(http, cfg.binance_data_url,
                                            timeout_s=cfg.http_timeout_s, retries=cfg.http_retries)
    oc = oanda_client or (OandaCandleClient(http, cfg.oanda_data_url, token, timeout_s=cfg.http_timeout_s,
                                            retries=cfg.http_retries) if token else None)
    summary = DownloadSummary()
    try:
        for sym in symbols:
            ins = app.instruments[sym]
            fetcher = oc if ins.venue == "oanda" else kc
            assert fetcher is not None
            todo: list[date] = []
            for d in days(start, end):
                tag = f"{ins.venue_symbol} {interval} {d}"
                if day_start_ms(d) + DAY_MS > now() * 1000:
                    summary.skipped_incomplete_day.append(tag)
                elif not overwrite and cache.has(ins.venue, ins.venue_symbol, interval, d):
                    summary.skipped_cached += 1
                else:
                    todo.append(d)
            # Runs of consecutive days, each fetched in one paginated call of at most ~one page
            # (1000 daily bars = 1000 days per request instead of one request per day).
            per_call = max(1, _LIMIT * interval_s(interval) * 1000 // DAY_MS)
            i = 0
            while i < len(todo):
                j = i + 1
                while j < len(todo) and j - i < per_call and (todo[j] - todo[j - 1]).days == 1:
                    j += 1
                lo = day_start_ms(todo[i])
                rows = await fetcher.fetch(ins.venue_symbol, interval, lo, day_start_ms(todo[j - 1]) + DAY_MS)
                by_day: dict[int, list[Kline]] = {}
                for k in rows:
                    by_day.setdefault((k.open_ms - lo) // DAY_MS, []).append(k)
                for n, d in enumerate(todo[i:j]):
                    got = by_day.get(n, [])
                    cache.write_day(ins.venue, ins.venue_symbol, interval, d, got)
                    summary.written.append(f"{ins.venue_symbol} {interval} {d} ({len(got)} klines)")
                i = j
    finally:
        if own:
            await http.aclose()
    return summary


def parse_date(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=UTC).date()
