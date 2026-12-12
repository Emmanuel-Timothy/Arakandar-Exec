"""OANDA v20 pricing stream (practice unless live): newline-delimited JSON over one long HTTP GET.

Messages: {"type":"PRICE","instrument":"EUR_USD","tradeable":true,"bids":[{"price":..}],..} and
{"type":"HEARTBEAT","time":..} roughly every 5s. Tick ts = local receive time (like Binance), so a
frozen stream ages out. Non-tradeable prices (market closed, halted) are never published: the risk
gate then sees the symbol go stale and rejects orders. On a heartbeat the last tradeable price of
each instrument is re-published (unchanged price, fresh stream) unless it is older than
restamp_max_age_s.
"""
from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable, Iterable
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx

from fluyt.feeds.base import Feed, QuoteCallback, Reconnect
from fluyt.feeds.config import OandaFeedConfig, ReconnectConfig
from fluyt.feeds.events import EventCallback, FeedEventKind
from fluyt.oanda import OandaCredentials

MAX_INSTRUMENTS = 200


class OandaFeed(Feed):
    venue = "oanda"

    def __init__(self, venue_symbols: Iterable[str], cfg: OandaFeedConfig, silent_after_s: float,
                 creds: OandaCredentials, on_quote: QuoteCallback, reconnect: ReconnectConfig,
                 on_event: EventCallback | None = None, clock: Callable[[], float] = time.time,
                 transport: httpx.AsyncBaseTransport | None = None) -> None:
        super().__init__("oanda", on_quote, reconnect, on_event, clock)
        self.symbols = sorted({s.upper() for s in venue_symbols})
        if not self.symbols:
            raise ValueError("OandaFeed needs at least one instrument")
        if len(self.symbols) > MAX_INSTRUMENTS:
            raise ValueError(f"OandaFeed: {len(self.symbols)} instruments > {MAX_INSTRUMENTS}")
        self.cfg, self.silent_after_s, self._creds = cfg, silent_after_s, creds
        self._transport = transport
        self.path = f"/v3/accounts/{creds.account_id}/pricing/stream"
        self._last: dict[str, tuple[Decimal, Decimal, float]] = {}  # tradeable: bid, ask, changed ts
        self._bad_this_session = 0

    def __repr__(self) -> str:
        return f"OandaFeed(live={self._creds.live}, instruments={self.symbols})"

    async def _session(self) -> None:
        self._bad_this_session = 0
        self._last.clear()  # never re-stamp a price from a previous connection
        timeout = httpx.Timeout(self.silent_after_s * 2, connect=self.cfg.open_timeout_s)
        async with httpx.AsyncClient(base_url=self._creds.stream_url, transport=self._transport,
                                     timeout=timeout, headers=self._creds.headers()) as http:
            async with http.stream("GET", self.path, params={
                    "instruments": ",".join(self.symbols), "snapshot": "true"}) as r:
                if r.status_code != 200:
                    body = (await r.aread())[:300].decode(errors="replace")
                    try:
                        msg = str(json.loads(body).get("errorMessage", ""))[:200]
                    except (ValueError, AttributeError):
                        msg = ""
                    raise RuntimeError(f"pricing stream HTTP {r.status_code} {msg}".strip())
                self._connected()
                opened = self._clock()
                lines = r.aiter_lines()
                while not self._stop.is_set():
                    if self._clock() - opened >= self.cfg.max_conn_age_s:
                        raise Reconnect("max connection age reached")
                    try:
                        line = await asyncio.wait_for(anext(lines), self.silent_after_s)
                    except TimeoutError:
                        self.event(FeedEventKind.FEED_SILENT, f"no message for {self.silent_after_s}s")
                        raise Reconnect("feed silent") from None
                    except StopAsyncIteration:
                        raise Reconnect("stream ended") from None
                    except httpx.HTTPError as e:  # no str(e): it may echo the URL (account id)
                        raise Reconnect(f"stream error: {type(e).__name__}") from None
                    if not line.strip():
                        continue
                    self._message()
                    self.handle(line)

    def handle(self, raw: str | bytes) -> None:
        now = self._clock()
        if len(raw) > self.cfg.max_line_bytes:
            return self._bad("message too large")
        try:
            msg = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            return self._bad("invalid JSON")
        if not isinstance(msg, dict):
            return self._bad("not an object")
        kind = msg.get("type")
        if kind == "HEARTBEAT":
            for sym, (bid, ask, changed) in list(self._last.items()):
                if now - changed <= self.cfg.restamp_max_age_s:
                    self._quote(sym, bid, ask, now)
            return None
        if kind != "PRICE":
            return None  # unknown message types are ignored (forward compatible)
        sym = msg.get("instrument")
        if not isinstance(sym, str):
            return self._bad("price without instrument")
        sym = sym.upper()
        if msg.get("tradeable") is not True:
            self._last.pop(sym, None)  # closed / halted: publish nothing, stop re-stamping
            return None
        try:
            bid = max(self._px(b) for b in msg["bids"])
            ask = min(self._px(a) for a in msg["asks"])
        except (KeyError, TypeError, ValueError, InvalidOperation):
            return self._bad("missing or unparseable bids/asks")
        self._last[sym] = (bid, ask, now)
        self._quote(sym, bid, ask, now)
        return None

    @staticmethod
    def _px(level: Any) -> Decimal:
        return Decimal(str(level["price"]))

    def _bad(self, why: str) -> None:
        self.health.bad_messages += 1
        self._bad_this_session += 1
        if self._bad_this_session == 1:
            self.event(FeedEventKind.ERROR, f"bad message: {why}")
