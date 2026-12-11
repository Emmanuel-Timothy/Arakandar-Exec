"""Download Binance spot klines into the local cache. Public market-data endpoint, no keys.
Every request: timeout, retry with jittered backoff on transport errors / 429 / 418 / 5xx."""
from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

import httpx

from fluyt.backtest.data import DAY_MS, DataError, Kline, KlineCache, day_start_ms, days, interval_s, parse_kline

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
                   kline_client: BinanceKlineClient | None = None) -> DownloadSummary:
    """Cache each UTC day in [start, end]. Days not yet finished are never cached (they would be
    incomplete forever). A finished day with fewer klines than expected (outage, listing day) is
    cached as-is; load_bars reports the gaps."""
    cache = cache or KlineCache(app.backtest.data_dir)
    cfg = app.backtest
    own = client is None and kline_client is None
    http = client or (httpx.AsyncClient() if kline_client is None else None)
    kc = kline_client or BinanceKlineClient(http, cfg.binance_data_url,  # type: ignore[arg-type]
                                            timeout_s=cfg.http_timeout_s, retries=cfg.http_retries)
    summary = DownloadSummary()
    try:
        for sym in symbols:
            ins = app.instruments.get(sym)
            if ins is None:
                raise DataError(f"{sym} not in instruments")
            if ins.venue != "binance":
                raise DataError(f"{sym}: only binance downloads are supported, got {ins.venue}")
            for d in days(start, end):
                tag = f"{ins.venue_symbol} {interval} {d}"
                lo = day_start_ms(d)
                if lo + DAY_MS > now() * 1000:
                    summary.skipped_incomplete_day.append(tag)
                    continue
                if not overwrite and cache.has(ins.venue, ins.venue_symbol, interval, d):
                    summary.skipped_cached += 1
                    continue
                rows = await kc.fetch(ins.venue_symbol, interval, lo, lo + DAY_MS)
                cache.write_day(ins.venue, ins.venue_symbol, interval, d, rows)
                summary.written.append(f"{tag} ({len(rows)} klines)")
    finally:
        if own and http is not None:
            await http.aclose()
    return summary


def parse_date(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=UTC).date()
