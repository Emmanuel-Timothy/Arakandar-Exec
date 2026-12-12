"""Restart safety end to end through Runtime: journal replay, crash recovery against (mock)
Binance, position check, single-instance lock, day rollover, heartbeat wiring."""
from __future__ import annotations

import asyncio
import json
import time
from decimal import Decimal

import httpx
import pytest

from fluyt.execution import ExecStatus
from fluyt.execution.journal import OrderJournal
from fluyt.manual import ManualOrderSpec, place_test_order
from fluyt.models import AssetClass, Fill, Order, OrderType, Side
from fluyt.monitoring import LogAlertSink
from fluyt.risk.day import day_key
from fluyt.runtime import BrokerKind, Runtime, StartupError
from tests.brokers.test_binance import FakeBinance
from tests.test_runtime import KEYS, mk_app, mk_rt, ticks

BTC = ManualOrderSpec("BTCUSD", Side.BUY, Decimal("0.1"))


def jrecs(tmp):
    return [json.loads(line) for line in (tmp / "orders.jsonl").read_text().splitlines()]


def binance_rt(tmp, fake: FakeBinance, **kw):
    return mk_rt(tmp, BrokerKind.BINANCE, env={**KEYS, **kw.pop("env", {})},
                 broker_kw={"transport": httpx.MockTransport(fake.handler)}, **kw)


def test_position_and_ids_survive_restart(tmp_path):
    rt = mk_rt(tmp_path)

    async def first():
        await rt.start()
        try:
            assert await rt.wait_for_price("BTCUSD", 5)
            [r] = await place_test_order(rt.app, rt.executor, rt.feeds.book, BTC)
            return r
        finally:
            await rt.shutdown("test")

    r = asyncio.run(first())
    assert r.status is ExecStatus.FILLED
    rt2 = mk_rt(tmp_path)  # same journal file: as after a restart
    assert rt2.gate.positions["BTCUSD"].qty == r.fill.qty
    assert rt2.gate.positions["BTCUSD"].avg_price == r.fill.price
    assert rt2.gate.day == day_key(time.time())

    async def second():
        await rt2.start()
        try:
            again = Order(r.order.client_order_id, "BTCUSD", AssetClass.CRYPTO, Side.SELL,
                          Decimal("0.1"), OrderType.MARKET, None, "manual-test", time.time(),
                          time.time())
            return await rt2.executor.submit(again)
        finally:
            await rt2.shutdown("test")

    dup = asyncio.run(second())
    assert dup.status is ExecStatus.REJECTED and "duplicate" in dup.reason
    assert not rt2.kill.is_tripped
    assert jrecs(tmp_path)[0]["t"] == "snapshot"  # compacted at startup


def test_second_instance_refused_while_first_runs(tmp_path):
    rt = mk_rt(tmp_path)
    with pytest.raises(StartupError, match="another running"):
        mk_rt(tmp_path)
    asyncio.run(rt.shutdown("test"))  # releases the lock
    mk_rt(tmp_path).journal.close()


def test_corrupt_journal_refuses_start(tmp_path):
    (tmp_path / "orders.jsonl").write_text("not json\n{}\n")
    with pytest.raises(StartupError, match="journal"):
        mk_rt(tmp_path)


def _crashed_mid_order(tmp, cid: str) -> Order:
    """Leave the journal as a crash right after sending would: intent written, no outcome."""
    o = Order(cid, "BTCUSD", AssetClass.CRYPTO, Side.BUY, Decimal("0.1"), OrderType.LIMIT,
              Decimal("101"), "manual-test", time.time() - 60, time.time() - 60)
    j = OrderJournal(tmp / "orders.jsonl")
    j.intent(o, time.time() - 60)
    j.close()
    return o


def test_crash_recovery_applies_fill_found_at_binance(tmp_path):
    fake = FakeBinance(time.time)
    o = _crashed_mid_order(tmp_path, "mac-dead0001-7")
    fake.fill_response({"symbol": "BTCUSDT", "newClientOrderId": o.client_order_id,
                        "quantity": "0.1", "side": "BUY", "type": "LIMIT"})
    rt = binance_rt(tmp_path, fake)

    async def go():
        await rt.start()
        await rt.shutdown("test")
    asyncio.run(go())
    assert rt.gate.positions["BTCUSD"].qty == Decimal("0.1")
    assert not rt.kill.is_tripped
    assert rt.journal.open_orders() == []
    assert [r["t"] for r in jrecs(tmp_path)] == ["snapshot", "fill", "done", "day"]
    assert fake.sent("/api/v3/account", "GET")  # positions verified before trading


def test_crash_recovery_unreachable_binance_stays_halted(tmp_path):
    fake = FakeBinance(time.time)
    _crashed_mid_order(tmp_path, "mac-dead0002-1")
    fake.script[("GET", "/api/v3/order")] = [lambda r: fake.json(503, {})] * 50
    rt = binance_rt(tmp_path, fake, app=mk_app(tmp_path, executor={
        **mk_app(tmp_path).executor.model_dump(), "broker_retries": 1, "backoff_base_s": 0.001,
        "backoff_max_s": 0.001}))

    async def go():
        await rt.start()
        await rt.shutdown("test")
    asyncio.run(go())
    assert rt.kill.is_tripped and "reconciled" in rt.kill.reason
    assert (tmp_path / "KILL").exists()  # persisted: the next start is halted too
    assert len(rt.journal.open_orders()) == 1


def test_balance_mismatch_at_startup_trips_kill(tmp_path):
    fake = FakeBinance(time.time)
    j = OrderJournal(tmp_path / "orders.jsonl")
    j.fill(Fill("old-1", "BTCUSD", AssetClass.CRYPTO, Side.BUY, Decimal("2"), Decimal("100"),
                Decimal("0"), time.time()), True)
    j.close()
    fake.balances = {"BTC": ("1", "0")}  # account holds less than the bot believes
    rt = binance_rt(tmp_path, fake)

    async def go():
        await rt.start()
        await rt.shutdown("test")
    asyncio.run(go())
    assert rt.kill.is_tripped and "do not match" in rt.kill.reason


def test_day_rollover_journaled_and_replayed(tmp_path):
    rt = mk_rt(tmp_path)

    async def go():
        await rt.start()
        await rt.shutdown("test")
    asyncio.run(go())
    days = [r for r in jrecs(tmp_path) if r["t"] == "day"]
    assert [d["day"] for d in days] == [day_key(time.time())]
    rt2 = mk_rt(tmp_path)
    assert rt2.gate.day == day_key(time.time())

    async def go2():
        await rt2.start()
        await rt2.shutdown("test")
    asyncio.run(go2())  # same day: no second rollover
    assert [r for r in jrecs(tmp_path) if r["t"] == "day"] == []  # folded into the snapshot


def test_heartbeat_required_without_url_refuses(tmp_path):
    app = mk_app(tmp_path, monitoring={"sinks": ["log"], "heartbeat_required": True})
    with pytest.raises(StartupError, match="FLUYT_HEARTBEAT_URL"):
        Runtime(app, env={}, feed_connect=ticks(), alert_sinks=[LogAlertSink()])


def test_heartbeat_pings_while_running(tmp_path):
    pings: list[str] = []
    transport = httpx.MockTransport(lambda r: pings.append(str(r.url)) or httpx.Response(200))
    rt = Runtime(mk_app(tmp_path), env={"FLUYT_HEARTBEAT_URL": "https://hc.example/x"},
                 feed_connect=ticks(), alert_sinks=[LogAlertSink()],
                 heartbeat_kw={"transport": transport})

    async def go():
        await rt.start()
        for _ in range(50):
            if pings:
                break
            await asyncio.sleep(0.01)
        assert rt.healthy()
        await rt.shutdown("test")
        assert not rt.healthy()
    asyncio.run(go())
    assert pings and pings[0] == "https://hc.example/x"
