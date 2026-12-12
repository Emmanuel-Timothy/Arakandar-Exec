"""Binance spot top-of-book feed: combined `<symbol>@bookTicker` stream, public, no API keys.

bookTicker carries no event time, so the tick timestamp is local receive time. A frozen or
dropped stream therefore still ages out (no messages -> no new ticks -> stale); a stream that the
network buffers and then replays would look fresh, which silent_after_s + ping timeouts bound.
"""
from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable, Iterable
from decimal import Decimal, InvalidOperation
from typing import Any

from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import ConnectionClosed

from fluyt.feeds.base import Feed, QuoteCallback, Reconnect
from fluyt.feeds.config import BinanceFeedConfig, ReconnectConfig
from fluyt.feeds.events import EventCallback, FeedEventKind

MAX_STREAMS = 1024  # Binance per-connection limit


class BinanceFeed(Feed):
    venue = "binance"

    def __init__(self, venue_symbols: Iterable[str], cfg: BinanceFeedConfig, silent_after_s: float,
                 on_quote: QuoteCallback, reconnect: ReconnectConfig,
                 on_event: EventCallback | None = None, clock: Callable[[], float] = time.time,
                 connect: Callable[..., Any] = ws_connect) -> None:
        super().__init__(self.venue, on_quote, reconnect, on_event, clock)
        self.symbols = sorted({s.upper() for s in venue_symbols})
        if not self.symbols:
            raise ValueError("BinanceFeed needs at least one symbol")
        if len(self.symbols) > MAX_STREAMS:
            raise ValueError(f"BinanceFeed: {len(self.symbols)} symbols > {MAX_STREAMS} streams/connection")
        self.cfg = cfg
        self.silent_after_s = silent_after_s
        self._connect = connect
        streams = "/".join(f"{s.lower()}@bookTicker" for s in self.symbols)
        self.url = f"{cfg.ws_url.rstrip('/')}/stream?streams={streams}"
        self._bad_this_session = 0

    async def _session(self) -> None:
        self._bad_this_session = 0
        async with self._connect(self.url, open_timeout=self.cfg.open_timeout_s,
                                 ping_interval=self.cfg.ping_interval_s, ping_timeout=self.cfg.ping_timeout_s,
                                 close_timeout=5, max_size=1 << 20) as ws:
            self._connected()
            opened = self._clock()
            while not self._stop.is_set():
                if self._clock() - opened >= self.cfg.max_conn_age_s:
                    raise Reconnect("max connection age reached")
                try:
                    raw = await asyncio.wait_for(ws.recv(), self.silent_after_s)
                except TimeoutError:
                    self.event(FeedEventKind.FEED_SILENT, f"no message for {self.silent_after_s}s")
                    raise Reconnect("feed silent") from None
                except ConnectionClosed as e:
                    raise Reconnect(f"connection closed: {e}") from None
                self._message()
                self.handle(raw)

    def handle(self, raw: str | bytes) -> None:
        recv_ts = self._clock()
        try:
            msg = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            return self._bad("invalid JSON")
        if not isinstance(msg, dict):
            return self._bad("not an object")
        if "id" in msg and ("result" in msg or "error" in msg):
            if "error" in msg:
                self.event(FeedEventKind.ERROR, f"control error: {msg['error']}")
            return None
        data = msg.get("data", msg)
        if not isinstance(data, dict):
            return self._bad("data not an object")
        if data.get("e") == "serverShutdown":
            raise Reconnect("server shutdown notice")
        s, b, a = data.get("s"), data.get("b"), data.get("a")
        if not (isinstance(s, str) and isinstance(b, str) and isinstance(a, str)):
            return self._bad("missing s/b/a")
        try:
            bid, ask = Decimal(b), Decimal(a)
        except InvalidOperation:
            return self._bad("unparseable price")
        self._quote(s.upper(), bid, ask, recv_ts)
        return None

    def _bad(self, why: str) -> None:
        self.health.bad_messages += 1
        self._bad_this_session += 1
        if self._bad_this_session == 1:
            self.event(FeedEventKind.ERROR, f"bad message: {why}")


class BinanceFuturesFeed(BinanceFeed):
    """Binance USD-M perpetuals top of book: same `<symbol>@bookTicker` combined stream and message
    shape (plus E/T times, unused: receive time is kept for one staleness rule across feeds)."""

    venue = "binance_futures"
