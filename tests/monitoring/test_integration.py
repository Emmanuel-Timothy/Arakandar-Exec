"""Real executor + RiskGate + PaperBroker, wired through build_monitoring from the example config."""
from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path

from fluyt.config import load_config
from fluyt.execution import ExecStatus, OrderExecutor, PaperBroker
from fluyt.execution.broker import BrokerError
from fluyt.models import Order
from fluyt.monitoring import build_monitoring
from fluyt.risk import KillSwitch, RiskGate
from tests.execution.conftest import Clock, Prices, mk_order
from tests.monitoring.helpers import RecSink, flush

EXAMPLE = Path(__file__).resolve().parents[2] / "config" / "fluyt.example.yaml"


class RejectFlatten(PaperBroker):
    async def submit_order(self, order: Order):
        if order.strategy_id == "risk_flatten":
            raise BrokerError("market closed")
        return await super().submit_order(order)


def build(tmp: Path, broker_cls=PaperBroker, sentinel: Path | None = None):
    app = load_config(EXAMPLE, env={})
    app = app.model_copy(update={
        "risk": app.risk.model_copy(update={"kill_switch_file": sentinel}),
        "executor": app.executor.model_copy(update={"log_path": str(tmp / "x.jsonl"),
                                                    "kill_poll_s": 0.002}),
        "monitoring": app.monitoring.model_copy(update={"poll_s": 0.005})})
    clock, kill = Clock(), KillSwitch(sentinel)
    prices = Prices(clock)
    prices.set("XAUUSD", "2000")
    gate = RiskGate(app.risk, kill)
    rec = RecSink("rec")
    mon, sink = build_monitoring(app, gate, prices, sinks=[rec], clock=clock)
    ex = OrderExecutor(app.executor, gate, broker_cls(prices), prices, kill, sink,
                       live=app.is_live, flatten_on_daily_loss=app.risk.flatten_on_daily_loss,
                       clock=clock)
    return ex, gate, kill, prices, clock, sink, mon, rec


async def drive(ex, sink, mon, body):
    sink.start()
    mon.start()
    t = asyncio.create_task(ex.run())
    try:
        await body()
    finally:
        await ex.stop()
        await t
        await sink.close()
        await asyncio.sleep(0.02)
        await mon.close()


def test_daily_loss_and_failed_flatten_alert(tmp_path):
    ex, gate, kill, prices, clock, sink, mon, rec = build(tmp_path, RejectFlatten)

    async def body():
        assert (await ex.submit(mk_order(clock, qty="2"))).status is ExecStatus.FILLED
        prices.set("XAUUSD", "1400")
        gate.update_price("XAUUSD", Decimal("1400"), clock())
        await asyncio.sleep(0.1)
        assert gate.positions["XAUUSD"].qty == 2  # flatten rejected by broker
        await flush(mon.alerts)
        titles = rec.titles()
        assert "DAILY LOSS LIMIT HIT: new orders stopped" in titles
        assert "Flatten FAILED for XAUUSD: position still open" in titles
        assert any(t.startswith("Flatten requested") for t in titles)

    asyncio.run(drive(ex, sink, mon, body))


def test_sentinel_kill_alerts_once(tmp_path):
    sentinel = tmp_path / "KILL"
    ex, gate, kill, prices, clock, sink, mon, rec = build(tmp_path, sentinel=sentinel)

    async def body():
        sentinel.touch()
        r = await ex.submit(mk_order(clock))
        assert r.status is ExecStatus.REJECTED
        await asyncio.sleep(0.05)
        await flush(mon.alerts)
        kills = [a for a in rec.got if a.key == "kill_switch"]
        assert len(kills) == 1 and "sentinel" in kills[0].detail

    asyncio.run(drive(ex, sink, mon, body))
