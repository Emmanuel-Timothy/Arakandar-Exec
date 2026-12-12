"""TrendEnsemble: the three rule votes, signal, sizing and caps, rebalance buffer, long/flat only,
base-asset buy fees, min notional, and full backtests through the real executor + risk gate."""
from __future__ import annotations

import functools
import math
import pickle
from decimal import Decimal

import pytest

from fluyt.backtest.engine import run_backtest
from fluyt.execution.executor import ExecStatus
from fluyt.models import Side
from fluyt.strategies import TrendEnsemble
from fluyt.strategies.trend_ensemble import breakout_update, momentum_vote, sma_vote
from fluyt.strategies.trend_vol import realized_vol
from fluyt.strategy import PortfolioView
from tests.fixtures.config import app_config, bars

D = Decimal
DAY = 86400.0
LOTS = {"BTCUSD": "0.00001", "ETHUSD": "0.0001"}


def ds(xs: list) -> list[Decimal]:
    return [D(str(x)) for x in xs]


def zigzag(n: int, start: float = 100.0, up: float = 1.02, down: float = 0.99) -> list[str]:
    out, p = [], start
    for i in range(n):
        p *= up if i % 2 == 0 else down
        out.append(f"{p:.6f}")
    return out


def small(**kw) -> TrendEnsemble:
    p = {"symbols": ["BTCUSD"], "capital": "10000", "target_vol": 0.5, "lookbacks": (2, 4),
         "vol_window": 4, "lot": "0.0001", "min_notional": "0", "rebalance_buffer": 0.0, **kw}
    return TrendEnsemble(**p)


def feed(s: TrendEnsemble, closes: list[str], pos: Decimal = D(0), symbol: str = "BTCUSD") -> list[list]:
    return [s.on_bar(b, PortfolioView(b.end_ts, {symbol: pos} if pos else {}))
            for b in bars(symbol, closes, step=DAY)]


def test_votes() -> None:
    assert momentum_vote(ds([1, 2, 3]), 2) == 1 and momentum_vote(ds([3, 2, 1]), 2) == -1
    assert momentum_vote(ds([2, 5, 2]), 2) == 0
    assert sma_vote(ds([1, 2, 3]), 3) == 1 and sma_vote(ds([3, 2, 1]), 3) == -1
    assert sma_vote(ds([9, 1, 2, 3]), 3) == 1  # only the last n count
    assert sma_vote(ds([2, 2]), 2) == 0
    # breakout: long at the n-high (inclusive), flat at the n//2-low, else keep the state
    assert breakout_update(0, ds([1, 2, 3, 4]), 4) == 1
    assert breakout_update(1, ds([4, 3, 5, 4.8, 4.9]), 4) == 1  # neither: keep
    assert breakout_update(1, ds([4, 5, 4.2, 4.1]), 4) == 0  # 2-bar low
    assert breakout_update(0, ds([1, 2]), 4) == 0  # too short for the high; at the 2-low -> flat
    assert breakout_update(1, ds([3]), 4) == 1  # too short for anything


@pytest.mark.parametrize("kw", [
    {"symbols": []}, {"symbols": ["A", "A"]}, {"capital": "0"}, {"target_vol": 0}, {"target_vol": 3},
    {"lookbacks": []}, {"lookbacks": [1]}, {"lookbacks": [2.5]}, {"lookbacks": [True]},
    {"vol_window": 1}, {"bars_per_year": 0}, {"max_weight": 0}, {"max_weight": 1.5},
    {"rebalance_buffer": 1}, {"lot": "0"}, {"lot": {"OTHER": "1"}}, {"min_notional": "-1"},
    {"buy_fee_rate": "0.1"}, {"rules": []}, {"rules": ["sma", "sma"]}, {"rules": ["rsi"]},
])
def test_params_validated(kw: dict) -> None:
    with pytest.raises(ValueError):
        small(**kw)


def test_signal_and_sizing_math() -> None:
    s = small(symbols=["BTCUSD", "ETHUSD"], lot={"BTCUSD": "0.0001", "ETHUSD": "0.001"}, max_weight=1.0)
    closes = zigzag(6)
    out = feed(s, closes)
    assert all(o == [] for o in out[:4])  # needs max(lookbacks, vol_window) + 1 closes
    [o] = out[4]
    # up-trend: momentum +1, sma +1, breakout: close 4 is the 4-bar high -> 1 for n=4; n=2 too
    assert s.signal("BTCUSD") is not None
    vol = realized_vol(ds(closes[:5]), 4, 365)
    assert vol is not None
    w = min(1.0, 1.0 * 0.5 / math.sqrt(2) / vol)
    expect = D(repr(10000 * w / float(closes[4])))
    assert (o.side, o.symbol, o.order_type.value) == (Side.BUY, "BTCUSD", "market")
    assert expect - D("0.0001") <= o.qty <= expect and o.qty % D("0.0001") == 0


def test_max_weight_caps_and_default_is_one_over_n() -> None:
    s = small(symbols=["BTCUSD", "ETHUSD"], lot=LOTS, target_vol=2.0)  # huge target: cap binds
    assert s.max_weight == 0.5
    [o] = feed(s, zigzag(6))[4]
    assert o.qty * D(zigzag(6)[4]) <= D(5000)
    assert o.qty * D(zigzag(6)[4]) > D(4999)


def test_down_trend_stays_flat_and_sells_longs_never_shorts() -> None:
    closes = zigzag(8, up=0.98, down=1.005)
    assert all(o == [] for o in feed(small(), closes))  # flat target, flat: nothing
    out = feed(small(), closes, pos=D("2"))
    sells = [o for oo in out for o in oo]
    assert sells and all(o.side is Side.SELL and o.qty == D(2) for o in sells)
    # a short left over (manual) is not this strategy's: never added to, never bought back
    assert all(o == [] for o in feed(small(), closes, pos=D("-1")))


def test_rebalance_buffer_and_flat_target_bypass() -> None:
    closes = zigzag(5)
    s = small(rebalance_buffer=0.2)
    for b in bars("BTCUSD", closes[:4], step=DAY):
        s.on_bar(b, PortfolioView(b.end_ts))
    last = bars("BTCUSD", closes, step=DAY)[4]
    s2 = pickle.loads(pickle.dumps(s))  # picklable mid-run, state included
    [o] = s.on_bar(last, PortfolioView(last.end_ts))
    tgt = o.qty
    assert s2.on_bar(last, PortfolioView(last.end_ts, {"BTCUSD": tgt * D("0.85")})) == []  # inside 20%
    assert s.on_bar(last, PortfolioView(last.end_ts)) == []  # duplicate bar ignored
    s3 = pickle.loads(pickle.dumps(s2))
    s3._last_end.clear()
    s3._closes["BTCUSD"].pop()
    [o3] = s3.on_bar(last, PortfolioView(last.end_ts, {"BTCUSD": tgt * D("0.5")}))
    assert (o3.side, o3.qty) == (Side.BUY, D("48.0727")) and tgt == D("96.1455")  # lot rounding down


def test_buy_fee_in_base_sells_what_the_wallet_holds_and_skips_dust() -> None:
    closes = zigzag(8, up=0.98, down=1.005)  # down: target 0
    pos = D("0.5")
    s = small(buy_fee_in_base=True, buy_fee_rate="0.001", lot="0.00001", min_notional="10")
    out = [o for oo in feed(s, closes, pos=pos) for o in oo]
    assert out and all(o.qty == D("0.4995") for o in out)  # 0.5 x (1 - 0.1%), rounded down
    # what is left after that sell (fee dust) is below min_notional: no order, no reject loop
    s2 = small(buy_fee_in_base=True, lot="0.00001", min_notional="10")
    assert all(o == [] for o in feed(s2, closes, pos=D("0.0005")))


def test_rules_subset_and_warm_up() -> None:
    s = small(rules=["breakout"])
    hist = bars("BTCUSD", zigzag(5), step=DAY)
    s.warm_up([*hist, *bars("ETHUSD", zigzag(5), step=DAY)])  # other symbols ignored
    assert s.signal("BTCUSD") == 1.0  # breakout alone, both lookbacks long
    nxt = bars("BTCUSD", zigzag(7), step=DAY)[6]  # an up day: still at the highs
    assert s.on_bar(nxt, PortfolioView(nxt.end_ts)) != []
    assert s.on_bar(bars("ETHUSD", zigzag(6), step=DAY)[5], PortfolioView(0)) == []


def crypto_app(**bt):
    return app_config(backtest={"max_fill_wait_s": 2 * DAY, "max_volume_participation": None, **bt})


async def test_backtest_long_in_uptrend_flat_in_downtrend_through_gate() -> None:
    up = zigzag(60, start=100.0, up=1.03, down=0.99)
    down = zigzag(60, start=float(up[-1]), up=0.97, down=1.01)
    data = {"BTCUSD": bars("BTCUSD", [*up, *down], step=DAY),
            "ETHUSD": bars("ETHUSD", [*up, *down], step=DAY)}
    f = functools.partial(TrendEnsemble, symbols=["BTCUSD", "ETHUSD"], capital="10000",
                          lookbacks=(5, 10, 20), vol_window=10, lot=LOTS)
    res = await run_backtest(crypto_app(fee_bps="10", slippage_bps="5"), f, data)
    assert res.halted is None
    assert all(r.status is ExecStatus.FILLED for r in res.reports), res.metrics.rejects_by_reason
    pos = {"BTCUSD": D(0), "ETHUSD": D(0)}
    peak = D(0)
    for fl in res.fills:
        pos[fl.symbol] += fl.side.sign * fl.qty
        assert pos[fl.symbol] >= 0  # never short
        assert pos[fl.symbol] * fl.price <= D(5000) * D("1.01")  # max_weight 0.5 of capital
        peak = max(peak, pos[fl.symbol])
    assert peak > 0  # bought in the up leg
    assert pos == {"BTCUSD": 0, "ETHUSD": 0}  # sold out in the down leg


async def test_backtest_gate_has_the_last_word() -> None:
    data = {"BTCUSD": bars("BTCUSD", zigzag(40, up=1.03), step=DAY)}
    f = functools.partial(TrendEnsemble, symbols=["BTCUSD"], lookbacks=(5, 10), vol_window=10)
    app = crypto_app()
    app = app.model_copy(update={"risk": app.risk.model_copy(update={"max_order_notional": D(10)})})
    res = await run_backtest(app, f, data)
    assert res.fills == [] and res.metrics.rejected > 0
    assert all(k.startswith("risk:") for k in res.metrics.rejects_by_reason)


def test_shipped_configs_build_and_fit_the_risk_limits() -> None:
    from pathlib import Path

    from fluyt.config import load_config
    root = Path(__file__).resolve().parents[2] / "config"
    for name in ("fluyt.example.yaml", "fluyt.crypto-backtest.yaml"):
        app = load_config(root / name, env={})
        sc = app.strategies["crypto_trend"]
        assert sc.enabled is False and sc.interval == "1d"
        s = sc.factory()()
        assert isinstance(s, TrendEnsemble) and set(s.symbols) <= set(app.instruments)
        per_coin = s.capital * Decimal(repr(s.max_weight))
        for sym in s.symbols:
            rs = app.risk.symbols[sym]
            cap = rs.max_position_notional or app.risk.max_position_notional_per_asset[rs.asset_class]
            assert per_coin <= cap, (name, sym)
    ex = load_config(root / "fluyt.example.yaml", env={}).strategies["crypto_trend"]
    assert ex.warmup_bars > 200 and ex.params["buy_fee_in_base"] is True
