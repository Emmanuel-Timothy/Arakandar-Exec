"""OANDA v20 historical candles (mid prices) for backtests. Practice host by default; needs only a
token (OANDA_PRACTICE_API_TOKEN), no account id. Every request: timeout, retry with jittered
backoff on transport errors / 429 / 5xx.

Candle volume is OANDA's TICK count, not traded units: forex backtests must set
backtest.max_volume_participation: null (the CLI refuses otherwise).
"""
from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Callable, Mapping
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx

from fluyt.backtest.data import DataError, Kline, interval_s, parse_kline
from fluyt.oanda import ENV_PRACTICE

log = logging.getLogger(__name__)
GRANULARITY = {"1m": "M1", "5m": "M5", "15m": "M15", "30m": "M30", "1h": "H1", "2h": "H2", "4h": "H4",
               "6h": "H6", "8h": "H8", "12h": "H12", "1d": "D"}
_MAX = 5000  # OANDA max candles per request
TOKEN_ENV = ENV_PRACTICE[0]


class OandaDownloadError(Exception):
    pass


def token_from_env(env: Mapping[str, str]) -> str:
    t = env.get(TOKEN_ENV, "").strip()
    if not t:
        raise OandaDownloadError(f"{TOKEN_ENV} must be set to download OANDA candles")
    return t


class OandaCandleClient:
    def __init__(self, client: httpx.AsyncClient, base_url: str, token: str, *, timeout_s: float = 10.0,
                 retries: int = 5, backoff_base_s: float = 0.5, backoff_max_s: float = 30.0,
                 sleep: Callable[[float], Any] = asyncio.sleep) -> None:
        self._c, self._url = client, base_url.rstrip("/")
        self._h = {"Authorization": f"Bearer {token}", "Accept-Datetime-Format": "UNIX"}
        self._timeout, self._retries = timeout_s, retries
        self._base, self._max, self._sleep = backoff_base_s, backoff_max_s, sleep

    def __repr__(self) -> str:
        return f"OandaCandleClient({self._url})"

    async def _get(self, instrument: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        attempt = 0
        while True:
            try:
                r = await self._c.get(f"{self._url}/v3/instruments/{instrument}/candles", params=params,
                                      headers=self._h, timeout=self._timeout)
                if r.status_code == 200:
                    data = r.json()
                    if not isinstance(data, dict) or not isinstance(data.get("candles"), list):
                        raise OandaDownloadError(f"unexpected response: {str(data)[:200]}")
                    return data["candles"]
                if r.status_code == 429 or r.status_code >= 500:
                    err = f"HTTP {r.status_code}"
                else:
                    raise OandaDownloadError(f"{instrument}: HTTP {r.status_code}: {r.text[:200]}")
            except httpx.TransportError as e:
                err = type(e).__name__  # no str(e): keep request details out of logs
            if attempt >= self._retries:
                raise OandaDownloadError(f"candles {instrument}: gave up after {attempt + 1} tries: {err}")
            delay = min(self._max, self._base * 2**attempt) * (0.5 + random.random() / 2)
            attempt += 1
            log.warning("oanda candles retry %d in %.1fs: %s", attempt, delay, err)
            await self._sleep(delay)

    async def fetch(self, instrument: str, interval: str, start_ms: int, end_ms: int) -> list[Kline]:
        """Complete mid-price candles with open time in [start_ms, end_ms)."""
        gran = GRANULARITY.get(interval)
        if gran is None:
            raise DataError(f"OANDA has no {interval!r} candles; one of {sorted(GRANULARITY)}")
        step_ms = interval_s(interval) * 1000
        out: list[Kline] = []
        cur = start_ms
        while cur < end_ms:
            to = min(end_ms, cur + _MAX * step_ms)
            rows = await self._get(instrument, {
                "price": "M", "granularity": gran, "from": f"{cur / 1000:.3f}", "to": f"{to / 1000:.3f}",
                "dailyAlignment": 0, "alignmentTimezone": "UTC"})
            for c in rows:
                if not c.get("complete"):
                    continue
                k = self._kline(c)
                if start_ms <= k.open_ms < end_ms and (not out or k.open_ms > out[-1].open_ms):
                    out.append(k)
            cur = to
        return out

    @staticmethod
    def _kline(c: dict[str, Any]) -> Kline:
        try:
            m = c["mid"]
            open_ms = int((Decimal(str(c["time"])) * 1000).to_integral_value())
        except (KeyError, TypeError, InvalidOperation) as e:
            raise DataError(f"bad OANDA candle {c!r}: {e!r}") from None
        return parse_kline([open_ms, m.get("o"), m.get("h"), m.get("l"), m.get("c"), c.get("volume", 0)])
