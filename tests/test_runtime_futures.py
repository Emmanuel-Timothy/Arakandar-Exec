"""Runtime wiring for --broker binance_futures: futures price feed, mock USD-M REST, margin snapshot
at startup, a short opened and bought back (reduceOnly) through the one executor and risk gate."""
from __future__ import annotations

import asyncio
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from fluyt.config import AppConfig
from fluyt.execution import ExecStatus
from fluyt.manual import ManualOrderSpec, place_test_order
from fluyt.models import Side
from fluyt.monitoring import LogAlertSink
from fluyt.runtime import BrokerKind, Runtime, StartupError, missing_env, preflight
from tests.brokers.test_binance_futures import FakeFutures
from tests.feeds.conftest import FakeConnect, FakeWs, bt

EXAMPLE = Path(__file__).resolve().parents[1] / "config" / "fluyt.futures.example.yaml"
KEYS = {"BINANCE_FUTURES_TESTNET_API_KEY": "k" * 16, "BINANCE_FUTURES_TESTNET_API_SECRET": "s" * 16}


def mk_app(tmp: Path, **over: Any) -> AppConfig:
    raw = yaml.safe_load(EXAMPLE.read_text())
    raw["risk"]["kill_switch_file"] = str(tmp / "KILL")
    raw["risk"]["reduce_only_file"] = str(tmp / "REDUCE_ONLY")
    raw["executor"].update(log_path=str(tmp / "exec.jsonl"), journal_path=str(tmp / "orders.jsonl"),
                           kill_poll_s=0.01)
    raw["monitoring"]["sinks"] = ["log"]
    raw["news"]["enabled"] = False
    raw.update(over)
    return AppConfig.model_validate(raw)


def feeds() -> FakeConnect:
    spot = FakeWs([bt("USDCUSDT", "0.9999", "1.0001"), None])
    fut = FakeWs([bt("BTCUSDT", "99990", "100010") for _ in range(3)] + [None])
    return FakeConnect([spot, fut])  # spot feed task is created first


def test_example_config_preflight_and_env(tmp_path):
    app = mk_app(tmp_path)
    preflight(app, BrokerKind.BINANCE_FUTURES, confirm_live=False)
    assert missing_env(app, BrokerKind.BINANCE_FUTURES, {}) == list(KEYS)
    with pytest.raises(StartupError, match="binance"):
        preflight(app, BrokerKind.BINANCE, confirm_live=False)
    no_section = mk_app(tmp_path, binance_futures=None)
    with pytest.raises(StartupError, match="binance_futures:"):
        preflight(no_section, BrokerKind.BINANCE_FUTURES, confirm_live=False)


def test_short_and_buy_back_end_to_end(tmp_path):
    fake = FakeFutures(time.time)
    conn = feeds()
    rt = Runtime(mk_app(tmp_path), BrokerKind.BINANCE_FUTURES, env=KEYS, feed_connect=conn,
                 alert_sinks=[LogAlertSink()], broker_kw={"transport": httpx.MockTransport(fake.handler)})

    async def go():
        await rt.start()
        try:
            assert rt.gate.margin_equity == Decimal(10_000)  # startup margin snapshot (USDT ~ USD)
            assert await rt.wait_for_price("BTCUSD", 5)
            return await place_test_order(rt.app, rt.executor, rt.feeds.book,
                                          ManualOrderSpec("BTCUSD", Side.SELL, Decimal("0.002")),
                                          round_trip=True, max_notional=Decimal(300))
        finally:
            await rt.shutdown("test")

    reports = asyncio.run(go())
    assert [r.status for r in reports] == [ExecStatus.FILLED, ExecStatus.FILLED], [r.reason for r in reports]
    assert any("fstream.binancefuture.com" in u for u in conn.urls)
    first, back = fake.sent("/fapi/v1/order", "POST")
    assert first.url.host == "demo-fapi.binance.com"
    p1, p2 = fake.params(first), fake.params(back)
    assert p1["side"] == "SELL" and "reduceOnly" not in p1
    assert p2["side"] == "BUY" and p2["reduceOnly"] == "true"
    assert fake.margin_type["BTCUSDT"] == "ISOLATED" and fake.leverage["BTCUSDT"] == 2
    assert fake.pos["BTCUSDT"] == 0 and not rt.gate.positions["BTCUSD"].qty
    assert fake.sent("/fapi/v1/allOpenOrders", "DELETE")  # shutdown backstop
