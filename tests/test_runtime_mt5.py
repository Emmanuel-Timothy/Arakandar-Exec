"""Runtime wiring for MetaTrader 5: preflight, CLI check, and a demo round trip through
feed -> price book -> risk gate -> executor -> MT5 adapter, all against the in-memory terminal."""
from __future__ import annotations

import asyncio
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import yaml

from fluyt.__main__ import EXIT_OK, EXIT_REFUSED, cmd_check
from fluyt.config import AppConfig
from fluyt.execution import ExecStatus
from fluyt.manual import ManualOrderSpec, place_test_order
from fluyt.models import Side
from fluyt.monitoring import LogAlertSink
from fluyt.runtime import BrokerKind, Runtime, StartupError, preflight, quote_pnl_symbols
from fluyt.strategy import Bar
from fluyt.strategy.live import StrategySet
from tests.brokers.fake_mt5 import ENV, LOGIN, PASSWORD, FakeMt5

CFG = Path(__file__).resolve().parents[1] / "config" / "fluyt.mt5.example.yaml"


def mt5_app(tmp: Path, **over: Any) -> AppConfig:
    raw = yaml.safe_load(CFG.read_text())
    raw["risk"]["kill_switch_file"] = str(tmp / "KILL")
    raw["risk"]["reduce_only_file"] = str(tmp / "RO")
    raw["executor"]["log_path"] = str(tmp / "exec.jsonl")
    raw["executor"]["journal_path"] = str(tmp / "orders.jsonl")
    raw["monitoring"]["sinks"] = ["log"]
    raw.update(over)
    return AppConfig.model_validate(raw)


def test_preflight_and_env(tmp_path):
    app = mt5_app(tmp_path)
    preflight(app, BrokerKind.MT5, confirm_live=False)
    assert quote_pnl_symbols(app) == ["EURGBP", "USDJPY"]  # mt5 fills carry quote prices
    with pytest.raises(StartupError, match="--broker oanda"):
        preflight(app, BrokerKind.OANDA, confirm_live=False)
    with pytest.raises(StartupError, match="`mt5:` section"):
        preflight(app.model_copy(update={"mt5": None}), BrokerKind.MT5, confirm_live=False)
    with pytest.raises(StartupError, match="MT5_DEMO_LOGIN, MT5_DEMO_PASSWORD, MT5_DEMO_SERVER"):
        Runtime(app, BrokerKind.SIM, env={}, alert_sinks=[LogAlertSink()])  # the feed logs in too
    live = mt5_app(tmp_path, mode="live", live_confirmed=True)
    with pytest.raises(StartupError, match="--confirm-live"):
        preflight(live, BrokerKind.MT5, confirm_live=False)
    with pytest.raises(StartupError, match="MT5_LOGIN"):
        Runtime(live, BrokerKind.MT5, env=ENV, confirm_live=True, alert_sinks=[LogAlertSink()])


def test_timeouts_must_fit_executor(tmp_path):
    with pytest.raises(ValueError, match="mt5.call_timeout_s"):
        mt5_app(tmp_path, mt5={"call_timeout_s": 4.5})


def test_cmd_check(tmp_path, capsys):
    app = mt5_app(tmp_path)
    assert cmd_check(app, BrokerKind.MT5, False, {}) == EXIT_REFUSED
    assert "MT5_DEMO_PASSWORD" in capsys.readouterr().err
    assert cmd_check(app, BrokerKind.MT5, False, ENV) == EXIT_OK
    out = capsys.readouterr().out
    assert "broker: mt5 (demo)" in out and PASSWORD not in out and str(LOGIN) not in out


def _run(rt: Runtime, body):
    async def go():
        await rt.start()
        try:
            return await body()
        finally:
            await rt.shutdown("test")
    return asyncio.run(go())


def test_demo_round_trip_end_to_end(tmp_path):
    fake = FakeMt5()
    rt = Runtime(mt5_app(tmp_path), BrokerKind.MT5, env=ENV, alert_sinks=[LogAlertSink()],
                 mt5_module=fake)
    assert "DEMO" in rt.venue

    async def body():
        assert await rt.wait_for_price("EURUSD", 5)
        return await place_test_order(rt.app, rt.executor, rt.feeds.book,
                                      ManualOrderSpec("EURUSD", Side.BUY, Decimal(1000)),
                                      round_trip=True, max_notional=Decimal(1500))

    reports = _run(rt, body)
    assert [r.status for r in reports] == [ExecStatus.FILLED, ExecStatus.FILLED], [r.reason for r in reports]
    deals = [r for r in fake.requests if r["action"] == 1]
    assert [(r["type"], r["volume"]) for r in deals] == [(0, 0.01), (1, 0.01)]
    assert fake.net.get("EURUSD") == 0 and rt.gate.positions["EURUSD"].qty == 0
    assert not rt.kill.is_tripped
    assert fake.initialized == 1  # feed and broker share ONE terminal session
    log = (tmp_path / "exec.jsonl").read_text()
    assert PASSWORD not in log


def test_unknown_position_at_broker_trips_kill_at_startup(tmp_path):
    fake = FakeMt5()
    fake.net["US500"] = -0.5  # a short the bot does not know about (e.g. opened by hand)
    rt = Runtime(mt5_app(tmp_path), BrokerKind.MT5, env=ENV, alert_sinks=[LogAlertSink()],
                 mt5_module=fake)

    async def body():
        return rt.kill.is_tripped, rt.kill.reason

    tripped, reason = _run(rt, body)
    assert tripped and "US500" in reason


def test_hedging_account_refused_at_start(tmp_path):
    fake = FakeMt5()
    fake.account.margin_mode = 2
    rt = Runtime(mt5_app(tmp_path, mt5={"startup_retries": 0}), BrokerKind.MT5, env=ENV,
                 alert_sinks=[LogAlertSink()], mt5_module=fake)
    with pytest.raises(RuntimeError, match="HEDGING"):
        _run(rt, lambda: asyncio.sleep(0))


def test_eurgbp_range_trade_end_to_end(tmp_path):
    """The example config's eurgbp_range: MT5 history -> warm-up -> signal from the EURUSD/GBPUSD legs -> risk gate -> executor ->
    an EURGBP deal on the (fake) terminal, then the exit at the mean."""
    fake, now = FakeMt5(), time.time()
    today = int(now // 86400) * 86400

    def history(name: str, tf: int, start: int, count: int) -> list[dict[str, float]]:
        px = [{"EURUSD": 1.1050 + (0.0010 if i % 2 else -0.0010), "GBPUSD": 1.3000}[name] for i in range(count)]
        return [{"time": today - (count - i) * 86400, "open": p, "high": p, "low": p, "close": p} for i, p in enumerate(px)]

    fake.copy_rates_from_pos = history  # type: ignore[attr-defined]
    raw = yaml.safe_load(CFG.read_text())["strategies"]
    raw["eurgbp_range"] |= {"enabled": True, "host_mode": "inline"}
    rt = Runtime(mt5_app(tmp_path, strategies=raw), BrokerKind.MT5, env=ENV, alert_sinks=[LogAlertSink()], mt5_module=fake)
    ss = StrategySet(rt.app, rt.executor, rt.feeds.book, rt.gate, rt.sink, rt.feeds.fx.rate, mt5=rt.feeds.mt5_session)

    async def day(eurusd: str) -> None:
        t = time.time()
        for s, p in (("EURUSD", eurusd), ("GBPUSD", "1.3000")):
            await ss.items[0].runner.handle_bar(Bar(s, t - 86400, t, *[Decimal(p)] * 4))  # type: ignore[union-attr]

    async def body():
        assert await rt.wait_for_price("EURGBP", 5)
        await ss.start()
        try:
            await day("1.0990")
            opened = dict(fake.net)
            await day("1.1060")
            return opened, [(r.status, r.reason) for r in ss.items[0].runner.reports]  # type: ignore[union-attr]
        finally:
            await ss.close()

    opened, reports = _run(rt, body)
    assert opened["EURGBP"] > 0 and set(opened) == {"EURGBP"}, reports
    assert [s for s, _ in reports] == [ExecStatus.FILLED] * 2, reports
    assert fake.net["EURGBP"] == 0 and not rt.kill.is_tripped
