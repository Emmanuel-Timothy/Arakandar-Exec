"""End to end on replayed prices, no network: `python -m fluyt run --broker sim --replay` with the
MA crossover strategy enabled. Strategy -> executor queue -> risk gate -> sim broker -> journal ->
alerts, then a restart rebuilds the same positions and day P&L from the journal."""
from __future__ import annotations

import argparse
import asyncio
import json
from decimal import Decimal as D
from pathlib import Path

from fluyt.__main__ import EXIT_OK, run, with_replay
from fluyt.monitoring import LogAlertSink
from fluyt.runtime import BrokerKind, Runtime
from tests.test_runtime import mk_app


def zigzag_csv(tmp: Path, n: int = 80) -> Path:
    rows = ["t,symbol,bid,ask"]
    for i in range(n):  # up 10 bars, down 10 bars: several fast/slow crossovers
        px = D(80000) + D(200) * (i % 20 if i % 20 < 10 else 20 - i % 20)
        rows += [f"{i},BTCUSD,{px - 4},{px + 4}"]
    p = tmp / "replay.csv"
    p.write_text("\n".join(rows) + "\n")
    return p


def test_strategy_trades_on_replayed_prices_and_restart_recovers(tmp_path: Path) -> None:
    app = mk_app(tmp_path)
    strat = app.strategies["ma_btc"].model_copy(update={
        "enabled": True, "interval": "1s", "warmup_bars": 0, "host_mode": "inline",
        "params": {**app.strategies["ma_btc"].params, "fast": 2, "slow": 4}})
    risk = app.risk.model_copy(update={"cooldown_after_exit_s": 0, "max_consecutive_losses": 0})
    fx = {"USDT": app.feeds.fx["USDT"].model_copy(update={"venue": None, "venue_symbol": None,
                                                          "fixed_rate": D(1)})}
    app = app.model_copy(update={"strategies": {"ma_btc": strat}, "risk": risk,
                                 "feeds": app.feeds.model_copy(update={"fx": fx})})
    app = with_replay(app, argparse.Namespace(replay=str(zigzag_csv(tmp_path)), replay_step=0.25,
                                              replay_end="stop"))
    args = argparse.Namespace(test_order=None, confirm_live=False, broker=BrokerKind.SIM,
                              no_strategies=False)

    async def go() -> int:
        rt = Runtime(app, BrokerKind.SIM, env={}, alert_sinks=[LogAlertSink()])
        task = asyncio.create_task(run(app, args, runtime=rt))
        await asyncio.sleep(14)
        rt.kill.trip("test over")  # stops new orders; run() keeps going until signalled
        task.cancel()
        try:
            return await task
        except asyncio.CancelledError:
            await rt.shutdown("test")
            return EXIT_OK

    asyncio.run(go())
    ev = [json.loads(x) for x in (tmp_path / "exec.jsonl").read_text().splitlines()]
    fills = [e for e in ev if e["event"] == "order_filled"]
    assert len(fills) >= 2 and {f["fill"]["side"] for f in fills} == {"buy", "sell"}
    assert all(f["order"]["strategy_id"] == "mac" for f in fills)
    pos = sum(D(f["fill"]["qty"]) * (1 if f["fill"]["side"] == "buy" else -1) for f in fills)
    (tmp_path / "KILL").unlink(missing_ok=True)
    rt2 = Runtime(app, BrokerKind.SIM, env={}, alert_sinks=[LogAlertSink()])
    try:
        assert rt2.gate.positions["BTCUSD"].qty == pos
        assert rt2.gate.realized_today != 0
    finally:
        rt2.journal.close()
