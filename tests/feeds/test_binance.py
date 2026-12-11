from __future__ import annotations

import asyncio
import json
from decimal import Decimal as D

import pytest
from websockets.exceptions import ConnectionClosedError

from fluyt.feeds.base import Reconnect, backoff_delay
from fluyt.feeds.binance import BinanceFeed
from fluyt.feeds.config import BinanceFeedConfig, ReconnectConfig
from fluyt.feeds.events import FeedEventKind as K
from tests.feeds.conftest import Clock, Events, FakeConnect, FakeWs, bt

FAST = ReconnectConfig(backoff_base_s=0.001, backoff_max_s=0.002, jitter=0)


def mk(sessions, silent=5.0, cfg=None, clock=None):
    quotes, ev = [], Events()
    conn = FakeConnect(sessions)
    f = BinanceFeed(["btcusdt", "USDCUSDT"], cfg or BinanceFeedConfig(), silent,
                    lambda *a: quotes.append(a), FAST, ev, clock or Clock(), connect=conn)
    return f, conn, quotes, ev


async def run_until_done(f, conn, timeout=2.0):
    t = asyncio.create_task(f.run())
    await asyncio.wait_for(conn.done.wait(), timeout)
    f.stop()
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t


def test_url_and_connect_options():
    f, conn, *_ = mk([])
    assert f.url == ("wss://stream.testnet.binance.vision/stream?streams="
                     "btcusdt@bookTicker/usdcusdt@bookTicker")
    asyncio.run(run_until_done(f, conn))
    kw = conn.kwargs[0]
    assert kw["open_timeout"] == 10 and kw["ping_interval"] == 20 and kw["ping_timeout"] == 20


def test_parses_combined_and_raw_messages():
    clock = Clock()
    f, conn, quotes, ev = mk([FakeWs([
        bt("BTCUSDT", "100.5", "101.5"),
        json.dumps({"u": 2, "s": "usdcusdt", "b": "0.9999", "B": "1", "a": "1.0001", "A": "1"}),
        json.dumps({"result": None, "id": 1}),
    ])], clock=clock)
    asyncio.run(_drive(f, conn, quotes, 2))
    assert quotes[0] == ("binance", "BTCUSDT", D("100.5"), D("101.5"), clock.t)
    assert quotes[1][1] == "USDCUSDT"
    assert f.health.messages == 3 and K.CONNECTED in ev.kinds()
    assert not f.health.connected and ev.kinds()[-1] is K.DISCONNECTED  # cancelled on stop


async def _drive(f, conn, quotes, n):
    t = asyncio.create_task(f.run())
    for _ in range(200):
        if len(quotes) >= n:
            break
        await asyncio.sleep(0.001)
    await asyncio.sleep(0.005)
    f.stop()
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t


def test_bad_messages_counted_one_event_per_session():
    f, conn, quotes, ev = mk([FakeWs(["not json", "[1]", json.dumps({"data": 3}),
                                      json.dumps({"data": {"s": "BTCUSDT", "b": "x", "a": "1"}}),
                                      json.dumps({"data": {"s": "BTCUSDT"}}),
                                      bt("BTCUSDT", "1", "1")])])
    asyncio.run(_drive(f, conn, quotes, 1))
    assert f.health.bad_messages == 5 and len(quotes) == 1
    assert len(ev.kinds(K.ERROR)) == 1


def test_server_shutdown_reconnects():
    shutdown = json.dumps({"stream": "!serverShutdown", "data": {"e": "serverShutdown", "E": 1, "T": 2}})
    f, conn, quotes, ev = mk([FakeWs([shutdown]), FakeWs([bt("BTCUSDT", "1", "1")])])
    asyncio.run(_drive(f, conn, quotes, 1))
    kinds = ev.kinds()
    assert kinds[:4] == [K.CONNECTED, K.DISCONNECTED, K.RECONNECTING, K.CONNECTED]
    assert "server shutdown" in ev[1].detail and len(conn.urls) == 2 and quotes


def test_silence_forces_reconnect():
    f, conn, quotes, ev = mk([FakeWs([None]), FakeWs([bt("BTCUSDT", "1", "1")])], silent=0.01)
    asyncio.run(_drive(f, conn, quotes, 1))
    assert ev.kinds()[:5] == [K.CONNECTED, K.FEED_SILENT, K.DISCONNECTED, K.RECONNECTING, K.CONNECTED]


def test_connection_closed_and_connect_errors_reconnect_with_backoff():
    f, conn, quotes, ev = mk([OSError("refused"), TimeoutError(),
                              FakeWs([ConnectionClosedError(None, None)]),
                              FakeWs([bt("BTCUSDT", "1", "1")])])
    asyncio.run(_drive(f, conn, quotes, 1))
    assert len(conn.urls) == 4 and f.health.reconnects == 3
    rec = ev.kinds(K.RECONNECTING)
    assert [r.detail.split()[1] for r in rec] == ["1", "2", "3"]
    assert len(ev.kinds(K.ERROR)) == 2  # connect failures; a clean close is not an error
    assert f.health.last_error.startswith("TimeoutError")


def test_max_connection_age_reconnects():
    clock = Clock()

    class AgingWs(FakeWs):
        async def recv(self):
            clock.t += 100
            return await super().recv()

    cfg = BinanceFeedConfig(max_conn_age_s=150)
    f, conn, quotes, ev = mk([AgingWs([bt("BTCUSDT", "1", "1")] * 3)], cfg=cfg, clock=clock)
    asyncio.run(run_until_done(f, conn))
    assert any("max connection age" in e.detail for e in ev.kinds(K.DISCONNECTED))
    assert len(quotes) == 2


def test_backoff_capped_and_jittered():
    rc = ReconnectConfig(backoff_base_s=1, backoff_max_s=8, jitter=0.5)
    assert [backoff_delay(n, rc, lambda: 0.5) for n in (1, 2, 3, 4, 10)] == [1, 2, 4, 8, 8]
    assert backoff_delay(1, rc, lambda: 0.0) == 0.5 and backoff_delay(1, rc, lambda: 1.0) == 1.5


def test_symbol_limits():
    with pytest.raises(ValueError):
        BinanceFeed([], BinanceFeedConfig(), 1, lambda *a: None, FAST)
    with pytest.raises(ValueError):
        BinanceFeed([f"S{i}" for i in range(1025)], BinanceFeedConfig(), 1, lambda *a: None, FAST)


def test_reconnect_exception_is_quiet():
    assert issubclass(Reconnect, Exception)
