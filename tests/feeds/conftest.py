from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

from fluyt.config import AppConfig, load_config
from fluyt.feeds.config import FeedsConfig, FxRateConfig
from fluyt.feeds.events import FeedEvent, FeedEventKind
from fluyt.instruments import Instrument
from tests.fixtures.async_tests import pytest_pyfunc_call  # noqa: F401

T0 = 1_800_000_000.0
EXAMPLE = Path(__file__).resolve().parents[2] / "config" / "fluyt.example.yaml"
BTC = Instrument(venue="binance", venue_symbol="BTCUSDT", base_asset="BTC", quote_ccy="USDT")
USDT_LIVE = FxRateConfig(venue="binance", venue_symbol="USDCUSDT", invert=True, max_deviation_pct=Decimal(1))


class Clock:
    def __init__(self) -> None:
        self.t = T0

    def __call__(self) -> float:
        return self.t


class Gate:
    def __init__(self) -> None:
        self.prices: list[tuple[str, Decimal, float]] = []

    def update_price(self, symbol: str, price: Decimal, ts: float, quote_price: Decimal | None = None) -> None:
        self.prices.append((symbol, price, ts))


class Events(list[FeedEvent]):
    def __call__(self, ev: FeedEvent) -> None:
        self.append(ev)

    def kinds(self, kind: FeedEventKind | None = None) -> list[Any]:
        return [e.kind for e in self] if kind is None else [e for e in self if e.kind is kind]


def bt(sym: str, bid: str, ask: str) -> str:
    return json.dumps({"stream": f"{sym.lower()}@bookTicker",
                       "data": {"u": 1, "s": sym, "b": bid, "B": "1", "a": ask, "A": "1"}})


class FakeWs:
    """Scripted connection: items are str messages, Exceptions to raise, or None = hang forever."""

    def __init__(self, script: list[Any]) -> None:
        self.script = list(script)

    async def recv(self) -> Any:
        await asyncio.sleep(0)
        if not self.script:
            await asyncio.Event().wait()
        item = self.script.pop(0)
        if item is None:
            await asyncio.Event().wait()
        if isinstance(item, BaseException):
            raise item
        return item


class FakeConnect:
    """Each call consumes one entry: a FakeWs, or an Exception raised on connect."""

    def __init__(self, sessions: list[Any]) -> None:
        self.sessions = list(sessions)
        self.urls: list[str] = []
        self.kwargs: list[dict[str, Any]] = []
        self.done = asyncio.Event()

    def __call__(self, url: str, **kw: Any) -> FakeConnect._Ctx:
        self.urls.append(url)
        self.kwargs.append(kw)
        return FakeConnect._Ctx(self)

    class _Ctx:
        def __init__(self, outer: FakeConnect) -> None:
            self.o = outer

        async def __aenter__(self) -> FakeWs:
            if not self.o.sessions:
                self.o.done.set()
                await asyncio.Event().wait()
            s = self.o.sessions.pop(0)
            if isinstance(s, BaseException):
                raise s
            return s

        async def __aexit__(self, *a: object) -> None:
            return None


def app_config(**feeds: Any) -> AppConfig:
    app = load_config(EXAMPLE, env={})
    fc = app.feeds.model_copy(update={"reconnect": app.feeds.reconnect.model_copy(
        update={"backoff_base_s": 0.001, "backoff_max_s": 0.002}), **feeds})
    return app.model_copy(update={"feeds": fc})


def feeds_cfg(**kw: Any) -> FeedsConfig:
    return FeedsConfig(**kw)
