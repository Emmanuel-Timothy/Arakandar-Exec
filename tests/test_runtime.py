"""Entry point + runtime wiring: real feeds (scripted websocket), gate, monitoring, executor,
PaperBroker or BinanceBroker (mock HTTP), and the manual test-order path."""
from __future__ import annotations

import argparse
import asyncio
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from fluyt.__main__ import (
    EXIT_OK, EXIT_REFUSED, EXIT_TEST_FAILED, build_parser, cmd_kill, cmd_reduce_only, main, run,
)
from fluyt.brokers.binance import TESTNET_URL
from fluyt.config import AppConfig, load_config
from fluyt.execution import ExecStatus
from fluyt.manual import (
    STRATEGY_ID, ManualOrderError, ManualOrderSpec, build_test_order, place_test_order,
)
from fluyt.models import Side
from fluyt.monitoring import LogAlertSink
from fluyt.runtime import BrokerKind, Runtime, StartupError, preflight
from tests.brokers.test_binance import FakeBinance
from tests.feeds.conftest import FakeConnect, FakeWs, bt

EXAMPLE = Path(__file__).resolve().parents[1] / "config" / "fluyt.example.yaml"
KEYS = {"BINANCE_TESTNET_API_KEY": "k" * 16, "BINANCE_TESTNET_API_SECRET": "s" * 16}


def cfg_dict(tmp: Path, **over: Any) -> dict[str, Any]:
    raw = yaml.safe_load(EXAMPLE.read_text())
    raw["risk"]["kill_switch_file"] = str(tmp / "KILL")
    raw["risk"]["reduce_only_file"] = str(tmp / "REDUCE_ONLY")
    raw["executor"]["log_path"] = str(tmp / "exec.jsonl")
    raw["executor"]["journal_path"] = str(tmp / "orders.jsonl")
    raw["executor"]["kill_poll_s"] = 0.01
    raw["monitoring"]["sinks"] = ["log"]
    raw.update(over)
    return raw


def mk_app(tmp: Path, **over: Any) -> AppConfig:
    return AppConfig.model_validate(cfg_dict(tmp, **over))


def write_cfg(tmp: Path, **over: Any) -> Path:
    p = tmp / "fluyt.yaml"
    p.write_text(yaml.safe_dump(json.loads(json.dumps(cfg_dict(tmp, **over), default=str))))
    return p


def ticks(n: int = 3, btc: tuple[str, str] = ("100.9", "101")) -> FakeConnect:
    msgs: list[Any] = []
    for _ in range(n):
        msgs += [bt("USDCUSDT", "0.9999", "1.0001"), bt("BTCUSDT", *btc)]
    return FakeConnect([FakeWs(msgs + [None])])


def mk_rt(tmp: Path, broker: BrokerKind = BrokerKind.SIM, app: AppConfig | None = None,
          **kw: Any) -> Runtime:
    return Runtime(app or mk_app(tmp), broker, env=kw.pop("env", {}), feed_connect=ticks(),
                   alert_sinks=[LogAlertSink()], **kw)


def events(tmp: Path) -> list[str]:
    return [json.loads(line)["event"] for line in (tmp / "exec.jsonl").read_text().splitlines()]


# ---- preflight / startup refusals -----------------------------------------------------------
def test_preflight_requires_kill_file(tmp_path):
    app = mk_app(tmp_path)
    app = app.model_copy(update={"risk": app.risk.model_copy(update={"kill_switch_file": None})})
    with pytest.raises(StartupError, match="kill_switch_file"):
        preflight(app, BrokerKind.SIM, confirm_live=False)


def test_require_broker_equity_live_needs_account_broker_paper_falls_back(tmp_path):
    from fluyt.config import LeverageConfig
    lev = LeverageConfig(capital=10_000, require_broker_equity=True)
    live = mk_app(tmp_path, mode="live", live_confirmed=True)
    live = live.model_copy(update={"risk": live.risk.model_copy(update={"leverage": lev})})
    with pytest.raises(StartupError, match="require_broker_equity"):
        preflight(live, BrokerKind.BINANCE, confirm_live=True)
    app = mk_app(tmp_path)
    app = app.model_copy(update={"risk": app.risk.model_copy(update={"leverage": lev})})
    rt = mk_rt(tmp_path, app=app)  # paper sim: no equity source, cap uses capital + P&L
    assert rt.gate.cfg.leverage is not None and not rt.gate.cfg.leverage.require_broker_equity


def test_live_needs_binance_and_confirm_flag(tmp_path):
    live = mk_app(tmp_path, mode="live", live_confirmed=True)
    with pytest.raises(StartupError, match="real broker"):
        preflight(live, BrokerKind.SIM, confirm_live=True)
    with pytest.raises(StartupError, match="--confirm-live"):
        preflight(live, BrokerKind.BINANCE, confirm_live=False)
    preflight(live, BrokerKind.BINANCE, confirm_live=True)  # both flags + CLI ack: allowed


def test_binance_needs_section_and_keys(tmp_path):
    raw = cfg_dict(tmp_path)
    raw.pop("binance")
    with pytest.raises(StartupError, match="binance"):
        preflight(AppConfig.model_validate(raw), BrokerKind.BINANCE, confirm_live=False)
    with pytest.raises(StartupError, match="BINANCE_TESTNET_API_KEY") as e:
        mk_rt(tmp_path, BrokerKind.BINANCE, env={})
    assert "s" * 16 not in str(e.value)


def test_binance_paper_is_testnet(tmp_path):
    rt = mk_rt(tmp_path, BrokerKind.BINANCE, env=KEYS)
    assert rt.mode == "PAPER" and rt.venue == TESTNET_URL and not rt.broker.is_live


def test_missing_telegram_env_is_refused(tmp_path):
    app = mk_app(tmp_path, monitoring={"sinks": ["log", "telegram"]})
    with pytest.raises(StartupError, match="telegram"):
        Runtime(app, env={})


# ---- manual test orders ---------------------------------------------------------------------
def test_spec_parse():
    s = ManualOrderSpec.parse("btcusd:BUY:0.0002")
    assert (s.symbol, s.side, s.qty) == ("BTCUSD", Side.BUY, Decimal("0.0002"))
    for bad in ("BTCUSD:buy", "BTCUSD:hold:1", "BTCUSD:buy:x", "BTCUSD:buy:-1", "BTCUSD:buy:NaN"):
        with pytest.raises(ManualOrderError):
            ManualOrderSpec.parse(bad)


class _P:
    def __init__(self, px: str, ts: float = 1.0) -> None:
        from fluyt.execution import Quote
        self.q = Quote(Decimal(px), ts)

    def latest(self, symbol: str):
        return self.q


def test_build_test_order_limits(tmp_path):
    app = mk_app(tmp_path)
    o = build_test_order(app, ManualOrderSpec("BTCUSD", Side.BUY, Decimal("0.1")), _P("100"))
    assert o.limit_price == Decimal("100.5") and o.strategy_id == STRATEGY_ID
    assert len(o.client_order_id) <= 36 and o.tick_ts == 1.0
    s = build_test_order(app, ManualOrderSpec("BTCUSD", Side.SELL, Decimal("0.1")), _P("100"))
    assert s.limit_price == Decimal("99.5")
    with pytest.raises(ManualOrderError, match="test cap"):
        build_test_order(app, ManualOrderSpec("BTCUSD", Side.BUY, Decimal("1")), _P("100"))
    with pytest.raises(ManualOrderError, match="slippage"):
        build_test_order(app, ManualOrderSpec("BTCUSD", Side.BUY, Decimal("0.1")), _P("100"),
                         slippage_pct=Decimal("5"))
    with pytest.raises(ManualOrderError, match="risk.symbols"):
        build_test_order(app, ManualOrderSpec("DOGE", Side.BUY, Decimal("1")), _P("100"))
    with pytest.raises(ManualOrderError, match="instruments"):
        build_test_order(app, ManualOrderSpec("XAUUSD", Side.BUY, Decimal("0.001")), _P("2000"))
    live = mk_app(tmp_path, mode="live", live_confirmed=True)
    with pytest.raises(ManualOrderError, match="live"):
        build_test_order(live, ManualOrderSpec("BTCUSD", Side.BUY, Decimal("0.1")), _P("100"))


# ---- end to end -------------------------------------------------------------------------------
def test_sim_round_trip_end_to_end(tmp_path):
    rt = mk_rt(tmp_path)

    async def go():
        await rt.start()
        try:
            assert await rt.wait_for_price("BTCUSD", 5)
            reports = await place_test_order(rt.app, rt.executor, rt.feeds.book,
                                             ManualOrderSpec("BTCUSD", Side.BUY, Decimal("0.1")),
                                             round_trip=True)
        finally:
            await rt.shutdown("test")
        return reports

    reports = asyncio.run(go())
    assert [r.status for r in reports] == [ExecStatus.FILLED, ExecStatus.FILLED]
    assert [r.order.side for r in reports] == [Side.BUY, Side.SELL]
    assert rt.gate.positions.get("BTCUSD") is None or rt.gate.positions["BTCUSD"].qty == 0
    ev = events(tmp_path)
    assert ev.count("order_filled") == 2
    assert {"runtime_starting", "executor_started", "executor_stopped",
            "shutdown_cancel_all_ok", "runtime_stopped"} <= set(ev)
    assert not rt.kill.is_tripped


def test_binance_testnet_order_end_to_end(tmp_path):
    fake = FakeBinance(__import__("time").time)
    rt = mk_rt(tmp_path, BrokerKind.BINANCE, env=KEYS,
               broker_kw={"transport": httpx.MockTransport(fake.handler)})

    async def go():
        await rt.start()
        try:
            assert await rt.wait_for_price("BTCUSD", 5)
            return await place_test_order(rt.app, rt.executor, rt.feeds.book,
                                          ManualOrderSpec("BTCUSD", Side.BUY, Decimal("0.1")))
        finally:
            await rt.shutdown("test")

    [r] = asyncio.run(go())
    assert r.status is ExecStatus.FILLED, r.reason
    [post] = fake.sent("/api/v3/order", "POST")
    assert post.url.host == "testnet.binance.vision"
    p = fake.params(post)
    assert p["type"] == "LIMIT" and p["timeInForce"] == "IOC" and p["newClientOrderId"].startswith("manual-")
    assert fake.sent("/api/v3/openOrders", "DELETE")  # shutdown cancel_all backstop
    assert rt.gate.positions["BTCUSD"].qty == r.fill.qty


def test_kill_command_halts_running_runtime(tmp_path):
    rt = mk_rt(tmp_path)

    async def go():
        await rt.start()
        try:
            assert await rt.wait_for_price("BTCUSD", 5)
            assert cmd_kill(rt.app, "test halt") == EXIT_OK
            await asyncio.sleep(0.05)
            return await place_test_order(rt.app, rt.executor, rt.feeds.book,
                                          ManualOrderSpec("BTCUSD", Side.BUY, Decimal("0.1")))
        finally:
            await rt.shutdown("test")

    [r] = asyncio.run(go())
    assert r.status is ExecStatus.REJECTED and "kill switch" in r.reason
    assert rt.kill.is_tripped and "kill_switch" in events(tmp_path)


def test_no_price_means_no_order(tmp_path):
    app = mk_app(tmp_path)
    rt = Runtime(app, env={}, feed_connect=FakeConnect([FakeWs([None])]), alert_sinks=[LogAlertSink()])

    async def go():
        args = build_parser().parse_args(["run", "--test-order", "BTCUSD:buy:0.1",
                                          "--price-timeout", "0.2", "--exit-after-test"])
        return await run(app, args, runtime=rt)

    assert asyncio.run(go()) == EXIT_TEST_FAILED
    assert "order_queued" not in events(tmp_path)


def test_cli_run_exit_after_test(tmp_path):
    app = mk_app(tmp_path)
    rt = mk_rt(tmp_path, app=app)
    args = build_parser().parse_args(["run", "--test-order", "BTCUSD:buy:0.1", "--round-trip",
                                      "--exit-after-test"])
    assert asyncio.run(run(app, args, runtime=rt)) == EXIT_OK
    assert "runtime_stopped" in events(tmp_path)


def test_executor_crash_trips_kill_and_shuts_down(tmp_path):
    app = mk_app(tmp_path)
    rt = mk_rt(tmp_path, app=app)

    async def boom() -> None:
        raise RuntimeError("boom")

    rt.executor.run = boom  # type: ignore[method-assign]
    args = build_parser().parse_args(["run"])
    assert asyncio.run(run(app, args, runtime=rt)) == 1
    assert rt.kill.is_tripped


# ---- CLI ------------------------------------------------------------------------------------
def test_cli_check_and_refusals(tmp_path, monkeypatch, capsys):
    for k in KEYS:
        monkeypatch.delenv(k, raising=False)
    cfg = write_cfg(tmp_path)
    assert main(["--config", str(cfg), "check"]) == EXIT_OK
    assert main(["--config", str(cfg), "check", "--broker", "binance"]) == EXIT_REFUSED
    assert "BINANCE_TESTNET_API_KEY" in capsys.readouterr().err
    for k, v in KEYS.items():
        monkeypatch.setenv(k, v)
    assert main(["--config", str(cfg), "check", "--broker", "binance"]) == EXIT_OK
    out = capsys.readouterr().out
    assert "testnet" in out and "s" * 16 not in out
    live = write_cfg(tmp_path, mode="live", live_confirmed=True)
    assert main(["--config", str(live), "run", "--broker", "binance"]) == EXIT_REFUSED
    assert "--confirm-live" in capsys.readouterr().err
    assert main(["--config", str(live), "run", "--broker", "binance", "--confirm-live",
                 "--test-order", "BTCUSD:buy:0.1"]) == EXIT_REFUSED  # no test orders when live
    assert main(["--config", str(tmp_path / "nope.yaml"), "check"]) == EXIT_REFUSED


def test_cli_kill_writes_sentinel(tmp_path):
    cfg = write_cfg(tmp_path)
    assert main(["--config", str(cfg), "kill", "going", "home"]) == EXIT_OK
    assert "going home" in (tmp_path / "KILL").read_text()
    assert load_config(cfg, env={}).risk.kill_switch_file == tmp_path / "KILL"


def test_parser_defaults_to_sim():
    a = build_parser().parse_args(["run"])
    assert isinstance(a, argparse.Namespace) and a.broker is BrokerKind.SIM and not a.confirm_live


# ---- strategies in `run` ----------------------------------------------------------------------
def _strategies(**boom: Any) -> dict[str, Any]:
    return {
        "mac": {"spec": "fluyt.strategies:MACrossover", "enabled": True, "interval": "1s",
                "params": {"fast": 2, "slow": 3}, "host_mode": "process"},
        "boom": {"spec": "tests.fixtures.strategies:Boom", "enabled": True, "interval": "1s",
                 "host_mode": "inline", "max_consecutive_errors": 1, **boom},
        "off": {"spec": "fluyt.strategies:MACrossover"},
    }


def _run_for(app: AppConfig, rt: Runtime, argv: list[str], seconds: float) -> int:
    import os
    import signal

    async def go() -> int:
        asyncio.get_running_loop().call_later(seconds, os.kill, os.getpid(), signal.SIGINT)
        return await run(app, build_parser().parse_args(argv), runtime=rt)

    return asyncio.run(go())


class StreamingWs(FakeWs):
    """A tick every 50 ms, forever."""

    def __init__(self) -> None:
        super().__init__([])
        self.n = 0

    async def recv(self) -> Any:
        await asyncio.sleep(0.05)
        self.n += 1
        return bt("USDCUSDT", "0.9999", "1.0001") if self.n % 2 else bt("BTCUSDT", "100.9", "101")


def test_run_starts_enabled_strategies_and_reports_a_stopped_one(tmp_path):
    app = mk_app(tmp_path, strategies=_strategies())
    rt = Runtime(app, env={}, alert_sinks=[LogAlertSink()],
                 feed_connect=FakeConnect([StreamingWs()]))
    assert _run_for(app, rt, ["run"], 3.5) == EXIT_OK
    ev = events(tmp_path)
    assert ev.count("strategy_started") == 2  # "off" is not enabled
    assert ev.count("strategy_stopped") == 1  # boom raised on its first bar; mac kept running
    assert "runtime_stopped" in ev and not rt.kill.is_tripped


def test_run_no_strategies_flag(tmp_path):
    app = mk_app(tmp_path, strategies=_strategies())
    rt = mk_rt(tmp_path, app=app)
    assert _run_for(app, rt, ["run", "--no-strategies"], 0.5) == EXIT_OK
    assert "strategy_started" not in events(tmp_path)


def test_run_refuses_bad_strategy_config(tmp_path):
    app = mk_app(tmp_path, strategies=_strategies(spec="nope.mod:X"))
    rt = mk_rt(tmp_path, app=app)
    with pytest.raises(StartupError, match="strategies"):
        asyncio.run(run(app, build_parser().parse_args(["run"]), runtime=rt))


def test_reduce_only_command_blocks_entries_in_running_runtime(tmp_path):
    rt = mk_rt(tmp_path)
    buy = ManualOrderSpec("BTCUSD", Side.BUY, Decimal("0.1"))

    async def go():
        await rt.start()
        try:
            assert await rt.wait_for_price("BTCUSD", 5)
            assert cmd_reduce_only(rt.app, "test", off=False) == EXIT_OK
            [blocked] = await place_test_order(rt.app, rt.executor, rt.feeds.book, buy)
            assert cmd_reduce_only(rt.app, "", off=True) == EXIT_OK
            [ok] = await place_test_order(rt.app, rt.executor, rt.feeds.book, buy)
            return blocked, ok
        finally:
            await rt.shutdown("test")

    blocked, ok = asyncio.run(go())
    assert blocked.status is ExecStatus.REJECTED and "reduce-only" in blocked.reason
    assert ok.status is ExecStatus.FILLED
    assert not rt.kill.is_tripped


def test_reduce_only_command_needs_file(tmp_path, capsys):
    app = mk_app(tmp_path)
    app = app.model_copy(update={"risk": app.risk.model_copy(update={"reduce_only_file": None})})
    assert cmd_reduce_only(app, "x", off=False) == EXIT_REFUSED
    assert "reduce_only_file" in capsys.readouterr().err


def test_run_reduce_only_flag_parses():
    assert build_parser().parse_args(["run", "--reduce-only"]).reduce_only
    a = build_parser().parse_args(["reduce-only", "--off"])
    assert a.cmd == "reduce-only" and a.off
