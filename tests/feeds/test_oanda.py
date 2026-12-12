from __future__ import annotations

import asyncio
import json
from decimal import Decimal as D

import httpx
import pytest

from fluyt.feeds.config import OandaFeedConfig, ReconnectConfig
from fluyt.feeds.events import FeedEventKind as K
from fluyt.feeds.oanda import OandaFeed
from fluyt.oanda import credentials
from tests.feeds.conftest import Clock, Events

FAST = ReconnectConfig(backoff_base_s=0.001, backoff_max_s=0.002, jitter=0)
CREDS = credentials({"OANDA_PRACTICE_API_TOKEN": "tok-SECRET", "OANDA_PRACTICE_ACCOUNT_ID": "101-001-1-001"},
                    live=False)


def price(inst: str, bid: str, ask: str, tradeable: bool = True) -> str:
    return json.dumps({"type": "PRICE", "instrument": inst, "time": "1800000000.1", "tradeable": tradeable,
                       "bids": [{"price": bid, "liquidity": 1e6}, {"price": str(D(bid) - D("0.0001"))}],
                       "asks": [{"price": ask, "liquidity": 1e6}, {"price": str(D(ask) + D("0.0001"))}]})


HB = json.dumps({"type": "HEARTBEAT", "time": "1800000005.0"})


def mk(clock=None, transport=None, silent=5.0, cfg=None):
    quotes, ev = [], Events()
    f = OandaFeed(["eur_usd", "XAU_USD"], cfg or OandaFeedConfig(), silent, CREDS,
                  lambda *a: quotes.append(a), FAST, ev, clock or Clock(), transport=transport)
    return f, quotes, ev


def test_price_uses_best_level_and_receive_time():
    clock = Clock()
    f, quotes, _ = mk(clock)
    f.handle(price("EUR_USD", "1.1000", "1.1002"))
    assert quotes == [("oanda", "EUR_USD", D("1.1000"), D("1.1002"), clock.t)]


def test_non_tradeable_not_published_and_stops_restamp():
    clock = Clock()
    f, quotes, _ = mk(clock)
    f.handle(price("EUR_USD", "1.1", "1.1002"))
    f.handle(price("EUR_USD", "1.1", "1.1002", tradeable=False))
    clock.t += 5
    f.handle(HB)
    assert len(quotes) == 1


def test_heartbeat_restamps_unchanged_price_until_max_age():
    clock = Clock()
    f, quotes, _ = mk(clock, cfg=OandaFeedConfig(restamp_max_age_s=10))
    f.handle(price("EUR_USD", "1.1", "1.1002"))
    clock.t += 5
    f.handle(HB)
    assert quotes[-1] == ("oanda", "EUR_USD", D("1.1"), D("1.1002"), clock.t)
    clock.t += 6  # price now 11s since last change > 10
    f.handle(HB)
    assert len(quotes) == 2


def test_bad_messages_counted_once_per_session():
    f, quotes, ev = mk()
    for raw in ("nope", "[]", json.dumps({"type": "PRICE", "tradeable": True}),
                json.dumps({"type": "PRICE", "instrument": "EUR_USD", "tradeable": True, "bids": [], "asks": []}),
                json.dumps({"type": "PRICE", "instrument": "EUR_USD", "tradeable": True,
                            "bids": [{"price": "x"}], "asks": [{"price": "1"}]})):
        f.handle(raw)
    f.handle(json.dumps({"type": "SOMETHING_NEW"}))
    assert quotes == [] and f.health.bad_messages == 5 and len(ev.kinds(K.ERROR)) == 1


class Stream(httpx.AsyncByteStream):
    def __init__(self, lines: list[str], hang: bool) -> None:
        self.lines, self.hang = lines, hang

    async def __aiter__(self):
        for ln in self.lines:
            yield (ln + "\n").encode()
            await asyncio.sleep(0)
        if self.hang:
            await asyncio.Event().wait()


def transport(sessions: list[tuple[int, list[str], bool]], seen: list[httpx.Request]):
    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(req)
        if not sessions:
            return httpx.Response(200, stream=Stream([], True))
        code, lines, hang = sessions.pop(0)
        if code != 200:
            return httpx.Response(code, json={"errorMessage": "Insufficient authorization"})
        return httpx.Response(200, stream=Stream(lines, hang))
    return httpx.MockTransport(handler)


async def test_session_auth_url_and_reconnect_on_error_and_silence():
    seen: list[httpx.Request] = []
    t = transport([(401, [], False), (200, [price("EUR_USD", "1.1", "1.1002"), HB], True)], seen)
    f, quotes, ev = mk(transport=t, silent=0.05)
    task = asyncio.create_task(f.run())
    for _ in range(200):
        await asyncio.sleep(0.01)
        if K.FEED_SILENT in ev.kinds() and len(seen) >= 3:
            break
    f.stop()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    r = seen[0]
    assert r.url.host == "stream-fxpractice.oanda.com"
    assert r.url.path == "/v3/accounts/101-001-1-001/pricing/stream"
    assert r.url.params["instruments"] == "EUR_USD,XAU_USD"
    assert r.headers["Authorization"] == "Bearer tok-SECRET"
    errs = [e.detail for e in ev.kinds(K.ERROR)]
    assert any("HTTP 401" in d for d in errs) and not any("tok-SECRET" in d or "101-001" in d for d in errs)
    assert quotes and quotes[0][1] == "EUR_USD"
    assert K.CONNECTED in ev.kinds() and K.FEED_SILENT in ev.kinds()
    assert "tok-SECRET" not in repr(f) and "tok-SECRET" not in repr(CREDS)


def test_live_uses_live_stream_host_and_env_names():
    live = credentials({"OANDA_API_TOKEN": "t", "OANDA_ACCOUNT_ID": "001-1"}, live=True)
    assert live.stream_url == "https://stream-fxtrade.oanda.com"
    with pytest.raises(RuntimeError, match="OANDA_API_TOKEN and OANDA_ACCOUNT_ID"):
        credentials({"OANDA_PRACTICE_API_TOKEN": "t", "OANDA_PRACTICE_ACCOUNT_ID": "1"}, live=True)
