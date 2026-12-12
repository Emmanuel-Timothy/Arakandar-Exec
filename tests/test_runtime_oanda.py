"""Runtime wiring for OANDA: preflight refusals, CLI check, and an end-to-end practice order through
feed -> price book -> risk gate -> executor -> OANDA adapter (all against mocks)."""
from __future__ import annotations

import asyncio
import functools
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

import fluyt.runtime as runtime_mod
from fluyt.__main__ import EXIT_OK, EXIT_REFUSED, cmd_check
from fluyt.config import AppConfig
from fluyt.execution import ExecStatus
from fluyt.feeds import FeedManager
from fluyt.manual import ManualOrderSpec, place_test_order
from fluyt.models import Side
from fluyt.monitoring import LogAlertSink
from fluyt.runtime import BrokerKind, Runtime, StartupError, preflight, untracked_quote_pnl
from tests.brokers.test_oanda import ACCT, TOKEN, FakeOanda
from tests.feeds.test_oanda import Stream, price

FX = Path(__file__).resolve().parents[1] / "config" / "fluyt.fx.example.yaml"
ENV = {"OANDA_PRACTICE_API_TOKEN": TOKEN, "OANDA_PRACTICE_ACCOUNT_ID": ACCT}
JPY = {"USDJPY": {"venue": "oanda", "venue_symbol": "USD_JPY", "base_asset": "USD", "quote_ccy": "JPY",
                  "hours": "fx"}}


def fx_dict(tmp: Path) -> dict[str, Any]:
    raw = yaml.safe_load(FX.read_text())
    raw["risk"]["kill_switch_file"] = str(tmp / "KILL")
    raw["executor"]["log_path"] = str(tmp / "exec.jsonl")
    from fluyt.execution.config import ExecutorConfig
    if "journal_path" in ExecutorConfig.model_fields:  # order journal (restart safety), when present
        raw["executor"]["journal_path"] = str(tmp / "orders.jsonl")
    raw["monitoring"]["sinks"] = ["log"]
    return raw


def fx_app(tmp: Path, **over: Any) -> AppConfig:
    raw = fx_dict(tmp)
    for k, v in over.items():
        if isinstance(v, dict) and isinstance(raw.get(k), dict):
            raw[k] = {**raw[k], **v}
        else:
            raw[k] = v
    return AppConfig.model_validate(raw)


def test_jpy_quoted_pairs_refused_for_runs_not_backtests(tmp_path):
    app = fx_app(tmp_path, instruments=JPY, risk={"symbols": {**fx_dict(tmp_path)["risk"]["symbols"],
                                                              "USDJPY": {"asset_class": "fx"}}},
                 feeds={"fx": {"JPY": {"venue": "oanda", "venue_symbol": "USD_JPY", "invert": True,
                                       "expected_rate": "0.0066", "max_deviation_pct": 25}}})
    assert untracked_quote_pnl(app) == ["USDJPY (quoted in JPY)"]
    with pytest.raises(StartupError, match="USDJPY"):
        preflight(app, BrokerKind.SIM, confirm_live=False)


def test_pegged_quote_currency_still_allowed(tmp_path):
    from tests.test_runtime import mk_app
    assert untracked_quote_pnl(mk_app(tmp_path)) == []  # BTCUSD quoted in USDT (1% bound)


def test_preflight_oanda_rules(tmp_path):
    app = fx_app(tmp_path)
    preflight(app, BrokerKind.OANDA, confirm_live=False)
    with pytest.raises(StartupError, match="--broker binance needs"):
        preflight(app, BrokerKind.BINANCE, confirm_live=False)
    with pytest.raises(StartupError, match="`oanda:` section"):
        preflight(app.model_copy(update={"oanda": None}), BrokerKind.OANDA, confirm_live=False)
    live = fx_app(tmp_path, mode="live", live_confirmed=True)
    with pytest.raises(StartupError, match="real broker"):
        preflight(live, BrokerKind.SIM, confirm_live=True)
    with pytest.raises(StartupError, match="--confirm-live"):
        preflight(live, BrokerKind.OANDA, confirm_live=False)
    preflight(live, BrokerKind.OANDA, confirm_live=True)


def test_runtime_refuses_without_oanda_env(tmp_path):
    with pytest.raises(StartupError, match="OANDA_PRACTICE_API_TOKEN, OANDA_PRACTICE_ACCOUNT_ID"):
        Runtime(fx_app(tmp_path), BrokerKind.SIM, env={}, alert_sinks=[LogAlertSink()])
    live = fx_app(tmp_path, mode="live", live_confirmed=True)
    with pytest.raises(StartupError, match="OANDA_API_TOKEN"):
        Runtime(live, BrokerKind.OANDA, env=ENV, confirm_live=True, alert_sinks=[LogAlertSink()])


def test_cmd_check(tmp_path, capsys):
    app = fx_app(tmp_path)
    assert cmd_check(app, BrokerKind.OANDA, False, {}) == EXIT_REFUSED
    assert "OANDA_PRACTICE_API_TOKEN" in capsys.readouterr().err
    assert cmd_check(app, BrokerKind.OANDA, False, ENV) == EXIT_OK
    out = capsys.readouterr().out
    assert "broker: oanda (practice)" in out and TOKEN not in out and ACCT not in out


def test_practice_order_end_to_end(tmp_path, monkeypatch):
    fake = FakeOanda()
    lines = [price("EUR_USD", "1.10000", "1.10010"), price("XAU_USD", "2000.0", "2000.5")]
    stream = httpx.MockTransport(lambda r: httpx.Response(200, stream=Stream(lines, hang=True)))
    monkeypatch.setattr(runtime_mod, "FeedManager", functools.partial(FeedManager, oanda_transport=stream))
    rt = Runtime(fx_app(tmp_path), BrokerKind.OANDA, env=ENV, alert_sinks=[LogAlertSink()],
                 broker_kw={"transport": httpx.MockTransport(fake.handler)})

    async def go():
        await rt.start()
        try:
            assert await rt.wait_for_price("EURUSD", 5)
            return await place_test_order(rt.app, rt.executor, rt.feeds.book,
                                          ManualOrderSpec("EURUSD", Side.BUY, Decimal("20")),
                                          round_trip=True)
        finally:
            await rt.shutdown("test")

    reports = asyncio.run(go())
    assert [r.status for r in reports] == [ExecStatus.FILLED, ExecStatus.FILLED], [r.reason for r in reports]
    posts = fake.sent(f"/v3/accounts/{ACCT}/orders", "POST")
    assert all(p.url.host == "api-fxpractice.oanda.com" for p in posts)
    bodies = [json.loads(p.content)["order"] for p in posts]
    assert [b["units"] for b in bodies] == ["20", "-20"]
    assert all(b["type"] == "LIMIT" and b["timeInForce"] == "IOC" for b in bodies)
    assert fake.sent(f"/v3/accounts/{ACCT}/pendingOrders")  # shutdown cancel_all backstop
    assert rt.gate.positions["EURUSD"].qty == 0 and not rt.kill.is_tripped
    log = (tmp_path / "exec.jsonl").read_text()
    assert TOKEN not in log and ACCT not in log
