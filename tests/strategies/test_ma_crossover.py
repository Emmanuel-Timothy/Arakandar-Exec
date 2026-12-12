"""MACrossover: signal rules, position bookkeeping, warm-up, and a full backtest through the real
executor + risk gate."""
from __future__ import annotations

import functools
import math
import pickle
from decimal import Decimal

import pytest

from fluyt.backtest.engine import run_backtest
from fluyt.execution.executor import ExecStatus
from fluyt.models import AssetClass, Fill, Side
from fluyt.strategies import MACrossover
from fluyt.strategies.ma_crossover import SMA
from fluyt.strategy import Bar, PortfolioView
from tests.fixtures.config import T0, app_config, bars

D = Decimal


def feed(s: MACrossover, closes: list[str], pos: str = "0", t0: float = T0) -> list[list]:
    """on_bar for each close; returns the intents per bar."""
    return [s.on_bar(b, PortfolioView(b.end_ts, {"BTCUSD": D(pos)} if D(pos) else {}))
            for b in bars("BTCUSD", closes, t0=t0)]


def fill(side: Side, qty: str, price: str = "100", fee: str = "0") -> Fill:
    return Fill("c", "BTCUSD", AssetClass.CRYPTO, side, D(qty), D(price), D(fee), T0)


def test_sma_exact() -> None:
    s = SMA(3)
    assert [s.update(D(x)) for x in "1234"] == [None, None, D(2), D(3)]


def test_params_validated() -> None:
    for kw in ({"fast": 5, "slow": 5}, {"fast": 0, "slow": 3}, {"fast": 2.5, "slow": 3},
               {"qty": "0"}, {"qty": "0.000015"}, {"lot_step": "0"}):
        with pytest.raises(ValueError):
            MACrossover(**kw)


def test_buys_only_on_cross_up_then_holds() -> None:
    s = MACrossover(fast=2, slow=3, qty="0.001", buy_fee_in_base=False)
    # SMA2 vs SMA3: falling, then a turn up crosses on the 5th bar
    out = feed(s, ["10", "9", "8", "7", "12", "13"])
    assert [len(o) for o in out] == [0, 0, 0, 0, 1, 0]  # 6th bar: fast still > slow, but no cross
    [buy] = out[4]
    assert (buy.side, buy.qty, buy.symbol) == (Side.BUY, D("0.001"), "BTCUSD")
    assert buy.order_type.value == "market" and buy.limit_price is None


def test_no_entry_when_already_above_at_first_signal() -> None:
    s = MACrossover(fast=2, slow=3)
    # rising from the start: fast > slow when both first exist -> that is not a cross
    assert all(o == [] for o in feed(s, ["1", "2", "3", "4", "5", "6"]))


def test_exit_sells_own_position_and_retries_until_filled() -> None:
    s = MACrossover(fast=2, slow=3, qty="0.001", buy_fee_in_base=False)
    feed(s, ["10", "9", "8", "7", "12"])
    s.on_fill(fill(Side.BUY, "0.001"))
    # gate holds more (a manual leftover): the strategy sells only its own 0.001
    out = feed(s, ["1", "1"], pos="0.003", t0=T0 + 5 * 3600)
    assert [(i.side, i.qty) for i in out[0]] == [(Side.SELL, D("0.001"))]
    assert [(i.side, i.qty) for i in out[1]] == [(Side.SELL, D("0.001"))]  # not filled -> retried
    s.on_fill(fill(Side.SELL, "0.001"))
    assert s.held == 0
    assert feed(s, ["1"], t0=T0 + 7 * 3600) == [[]]


def test_exit_capped_at_gate_position() -> None:
    s = MACrossover(fast=2, slow=3, buy_fee_in_base=False)
    feed(s, ["10", "9", "8", "7", "12"])
    s.on_fill(fill(Side.BUY, "0.001"))
    [out] = feed(s, ["1"], pos="0.0004", t0=T0 + 5 * 3600)
    assert out[0].qty == D("0.0004")
    [out] = feed(s, ["1"], pos="0", t0=T0 + 6 * 3600)
    assert out == []  # nothing in the gate: never sells what is not there


def test_buy_fee_in_base_rounds_exit_down_and_dust_is_flat() -> None:
    s = MACrossover(fast=2, slow=3, qty="0.001")
    feed(s, ["10", "9", "8", "7", "12"])
    # 0.1% fee taken in BTC: account gets 0.000999 BTC; fill reports 0.001 and fee 0.1 USD @ 100
    s.on_fill(fill(Side.BUY, "0.001", price="100", fee="0.0001"))
    assert s.held == D("0.000999")
    [out] = feed(s, ["1"], pos="0.001", t0=T0 + 5 * 3600)
    assert out[0].qty == D("0.00099")  # rounded down to lot_step
    s.on_fill(fill(Side.SELL, "0.00099"))
    assert s.held == D("0.000009")  # dust < lot_step counts as flat: it can enter again
    out = feed(s, ["1", "9"], t0=T0 + 6 * 3600)
    assert [len(o) for o in out] == [0, 1] and out[1][0].side is Side.BUY


def test_duplicate_and_foreign_bars_ignored() -> None:
    s = MACrossover(fast=2, slow=3)
    b = bars("BTCUSD", ["10"])[0]
    s.on_bar(b, PortfolioView(b.end_ts))
    s.on_bar(b, PortfolioView(b.end_ts))
    assert len(s._slow._w) == 1
    e = Bar("ETHUSD", T0, T0 + 3600, D(1), D(1), D(1), D(1))
    assert s.on_bar(e, PortfolioView(T0)) == []


def test_warm_up_primes_averages_without_orders() -> None:
    hist = bars("BTCUSD", ["10", "9", "8", "7"])
    s = MACrossover(fast=2, slow=3)
    assert s.warm_up(hist) is None
    # first live bar can already be a crossover
    [out] = feed(s, ["12"], t0=T0 + 4 * 3600)
    assert len(out) == 1 and out[0].side is Side.BUY


def test_picklable_for_process_host() -> None:
    f = functools.partial(MACrossover, fast=3, slow=7, qty="0.002")
    s = pickle.loads(pickle.dumps(f))()
    assert (s.fast_n, s.slow_n, s.qty, s.strategy_id) == (3, 7, D("0.002"), "mac")


async def test_backtest_round_trips_through_real_order_path() -> None:
    """Sine-wave prices: several crossovers. Every entry is followed by an exit, all fills pass the
    real risk gate, and the strategy never sells more than it bought."""
    closes = [f"{30000 + 3000 * math.sin(i / 15):.2f}" for i in range(400)]
    app = app_config(backtest={"fee_bps": 10, "slippage_bps": 2})
    res = await run_backtest(app, functools.partial(MACrossover, fast=5, slow=20, qty="0.01",
                                                       buy_fee_in_base=False),  # sim fees in cash
                             {"BTCUSD": bars("BTCUSD", closes)}, run_id="t1")
    assert res.halted is None
    assert all(r.status is ExecStatus.FILLED for r in res.reports), [r.reason for r in res.reports]
    sides = [f.side for f in res.fills]
    assert len(sides) >= 6 and sides[0] is Side.BUY
    assert all(a != b for a, b in zip(sides, sides[1:]))  # strictly alternating buy/sell
    net = sum((f.qty if f.side is Side.BUY else -f.qty) for f in res.fills)
    assert net in (D(0), D("0.01"))  # flat, or one open entry
    assert all(f.client_order_id.startswith("mac-t1-") for f in res.fills)
    assert res.metrics.closed_trades >= 3


async def test_backtest_risk_gate_still_decides() -> None:
    closes = [f"{30000 + 3000 * math.sin(i / 15):.2f}" for i in range(200)]
    app = app_config(risk={"max_order_notional": 100})  # 0.01 BTC ~ 300 USD > cap
    res = await run_backtest(app, functools.partial(MACrossover, fast=5, slow=20, qty="0.01"),
                             {"BTCUSD": bars("BTCUSD", closes)})
    assert res.fills == [] and res.metrics.rejects_by_reason.get("risk:max_order_notional", 0) >= 1


def test_backtest_cli_runs_config_strategy_by_name(tmp_path) -> None:
    import json
    from datetime import date

    import yaml

    from fluyt.backtest.__main__ import main
    from fluyt.backtest.data import KlineCache, parse_kline

    data_dir = tmp_path / "klines"
    app = app_config(backtest={"data_dir": str(data_dir)}, strategies={
        "ma_btc": {"spec": "fluyt.strategies:MACrossover", "interval": "1h",
                   "params": {"symbol": "BTCUSD", "fast": 3, "slow": 8, "qty": "0.01"}}})
    cfg_path = tmp_path / "fluyt.yaml"
    cfg_path.write_text(yaml.safe_dump(json.loads(app.model_dump_json())))
    closes = [f"{30000 + 3000 * math.sin(i / 6):.2f}" for i in range(72)]
    all_bars = bars("BTCUSD", closes)
    c = KlineCache(data_dir)
    for day in range(3):
        rows = [parse_kline([int(b.start_ts * 1000), str(b.open), str(b.high), str(b.low), str(b.close), "10"])
                for b in all_bars[day * 24:(day + 1) * 24]]
        c.write_day("binance", "BTCUSDT", "1h", date(2026, 1, 1 + day), rows)
    out = tmp_path / "out"
    # no --symbols / --interval: taken from the config entry (enabled: false is fine for backtests)
    assert main(["--config", str(cfg_path), "run", "--strategy", "ma_btc", "--start", "2026-01-01",
                 "--end", "2026-01-03", "--out", str(out)]) == 0
    m = json.loads((out / "metrics.json").read_text())
    assert m["fills"] >= 2 and m["rejected"] == 0 and m["days"] == 3
