"""Executor + real RiskGate + PaperBroker, wired from the example config."""
from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path

from fluyt.config import load_config
from fluyt.execution import ExecStatus, LogSink, OrderExecutor, PaperBroker
from fluyt.models import Side
from fluyt.risk import KillSwitch, RiskGate
from tests.execution.conftest import Clock, Prices, mk_order

EXAMPLE = Path(__file__).resolve().parents[2] / "config" / "fluyt.example.yaml"


def build(tmp: Path, sentinel: Path | None = None):
    app = load_config(EXAMPLE, env={})
    risk = app.risk.model_copy(update={"kill_switch_file": sentinel})
    app = app.model_copy(update={"risk": risk, "executor": app.executor.model_copy(
        update={"log_path": str(tmp / "x.jsonl"), "kill_poll_s": 0.002})})
    clock, kill = Clock(), KillSwitch(sentinel)
    prices = Prices(clock)
    prices.set("XAUUSD", "2000")
    gate = RiskGate(app.risk, kill)
    sink = LogSink(app.executor.log_path)
    ex = OrderExecutor(app.executor, gate, PaperBroker(prices), prices, kill, sink,
                       live=app.is_live, flatten_on_daily_loss=app.risk.flatten_on_daily_loss,
                       clock=clock)
    return ex, gate, kill, prices, clock, sink


async def _drive(ex, sink, body):
    sink.start()
    t = asyncio.create_task(ex.run())
    try:
        await body()
    finally:
        await ex.stop()
        await t
        await sink.close()


def test_real_gate_fill_limit_and_position(tmp_path):
    ex, gate, kill, prices, clock, sink = build(tmp_path)

    async def body():
        r = await ex.submit(mk_order(clock, qty="2"))  # 4000 notional < 5000 order cap
        assert r.status is ExecStatus.FILLED
        assert gate.positions["XAUUSD"].qty == Decimal("2")
        big = await ex.submit(mk_order(clock, qty="3"))  # 6000 > max_order_notional
        assert big.status is ExecStatus.REJECTED and big.reason.startswith("risk:")
        stale = await ex.submit(mk_order(clock, qty="1", tick_age=60))
        assert stale.status is ExecStatus.REJECTED and "tick age" in stale.reason

    asyncio.run(_drive(ex, sink, body))


def test_real_gate_daily_loss_flattens(tmp_path):
    ex, gate, kill, prices, clock, sink = build(tmp_path)

    async def body():
        assert (await ex.submit(mk_order(clock, qty="2"))).status is ExecStatus.FILLED
        prices.set("XAUUSD", "1400")  # -1200 unrealized > max_daily_loss 1000
        gate.update_price("XAUUSD", Decimal("1400"), clock())
        await asyncio.sleep(0.05)  # no new order needed: the watcher sees the halt
        assert gate.positions["XAUUSD"].qty == 0
        r = await ex.submit(mk_order(clock, qty="1"))
        assert r.status is ExecStatus.REJECTED  # still halted for the day

    asyncio.run(_drive(ex, sink, body))


def test_real_gate_sentinel_kill(tmp_path):
    sentinel = tmp_path / "KILL"
    ex, gate, kill, prices, clock, sink = build(tmp_path, sentinel)

    async def body():
        sentinel.touch()
        r = await ex.submit(mk_order(clock, side=Side.BUY))
        assert r.status is ExecStatus.REJECTED and "kill switch" in r.reason

    asyncio.run(_drive(ex, sink, body))
