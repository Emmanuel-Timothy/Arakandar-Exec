"""TrendVolTarget: signal, vol, sizing, rebalance buffer, long-only, and full backtests through the
real executor + risk gate (shorts, flips)."""
from __future__ import annotations

import functools
import math
import pickle
from decimal import Decimal

import pytest

from fluyt.backtest.engine import run_backtest
from fluyt.execution.executor import ExecStatus
from fluyt.models import Side
from fluyt.strategies import TrendVolTarget
from fluyt.strategies.trend_vol import realized_vol, trend_signal
from fluyt.strategy import Bar, PortfolioView
from tests.fixtures.config import T0, app_config, bars

D = Decimal
DAY = 86400.0


def ds(xs: list[float | int | str]) -> list[Decimal]:
    return [D(str(x)) for x in xs]


def zigzag(n: int, start: float = 100.0, up: float = 1.01, down: float = 0.995) -> list[str]:
    """Alternating up/down closes: non-zero vol, net drift up when up*down > 1."""
    out, p = [], start
    for i in range(n):
        p *= up if i % 2 == 0 else down
        out.append(f"{p:.6f}")
    return out


def test_trend_signal() -> None:
    assert trend_signal(ds([1, 2, 3]), (3,)) is None  # needs lookback + 1 closes
    assert trend_signal(ds([1, 2, 3]), (2,)) == 1.0
    assert trend_signal(ds([1, 2, 3, 4]), (1, 2, 3)) == 1.0
    assert trend_signal(ds([4, 3, 2, 1]), (1, 2, 3)) == -1.0
    # last=3: vs 2 (n=1) up, vs 5 (n=2) down, vs 1 (n=3) up -> (1 - 1 + 1) / 3
    assert trend_signal(ds([1, 5, 2, 3]), (1, 2, 3)) == pytest.approx(1 / 3)
    assert trend_signal(ds([2, 2]), (1,)) == 0.0


def test_realized_vol() -> None:
    assert realized_vol(ds([1, 2]), 2, 260) is None
    assert realized_vol(ds([1, 1, 1, 1]), 3, 260) is None  # zero variance
    xs = ds([100, 101, 100, 102, 101])
    rets = [math.log(b / a) for a, b in zip([100, 101, 100, 102], [101, 100, 102, 101])]
    m = sum(rets) / 4
    sd = math.sqrt(sum((r - m) ** 2 for r in rets) / 3)
    assert realized_vol(xs, 4, 260) == pytest.approx(sd * math.sqrt(260))
    assert realized_vol(ds([7, *[100, 101, 100, 102, 101]]), 4, 260) == pytest.approx(sd * math.sqrt(260))


@pytest.mark.parametrize("kw", [
    {"symbols": []}, {"symbols": ["A", "A"]}, {"capital": "0"}, {"target_vol": 0}, {"target_vol": 2},
    {"lookbacks": []}, {"lookbacks": [0]}, {"lookbacks": [2.5]}, {"lookbacks": [True]},
    {"vol_window": 1}, {"bars_per_year": 0}, {"max_notional": "-1"}, {"rebalance_buffer": 1},
    {"rebalance_buffer": -0.1}, {"lot": "0"},
])
def test_params_validated(kw: dict) -> None:
    with pytest.raises(ValueError):
        TrendVolTarget(**kw)


def feed(s: TrendVolTarget, symbol: str, closes: list[str], pos: Decimal = D(0)) -> list[list]:
    return [s.on_bar(b, PortfolioView(b.end_ts, {symbol: pos} if pos else {}))
            for b in bars(symbol, closes, step=DAY)]


def test_sizing_math_and_long_entry() -> None:
    s = TrendVolTarget(symbols=["EURUSD", "GBPUSD", "AUDUSD", "USDJPY"], capital="100000", target_vol=0.10,
                       lookbacks=(2, 4), vol_window=4, bars_per_year=260, rebalance_buffer=0.0)
    closes = zigzag(6)
    out = feed(s, "EURUSD", closes)
    assert all(o == [] for o in out[:4])  # needs max(lookback, vol_window) + 1 closes
    vol = realized_vol(ds(closes[:5]), 4, 260)
    sig = trend_signal(ds(closes[:5]), (2, 4))
    assert vol is not None and sig == 1.0
    expect = int(100000 * (0.10 / 2) / vol / float(closes[4]))  # per-pair vol = 10% / sqrt(4)
    [o] = out[4]
    assert (o.side, o.symbol, o.order_type.value) == (Side.BUY, "EURUSD", "market")
    assert abs(int(o.qty) - expect) <= 1 and o.qty == o.qty.to_integral_value()
    assert s.per_symbol_vol == pytest.approx(0.05)


def test_short_when_trend_down_and_cap() -> None:
    s = TrendVolTarget(symbols=["EURUSD"], lookbacks=(2, 4), vol_window=4, max_notional="5000",
                       rebalance_buffer=0.0)
    out = feed(s, "EURUSD", zigzag(6, up=0.99, down=1.004))
    [o] = out[4]
    assert o.side is Side.SELL
    assert o.qty * D(zigzag(6, up=0.99, down=1.004)[4]) <= D(5000)


def test_long_only_goes_flat_instead_of_short() -> None:
    s = TrendVolTarget(symbols=["EURUSD"], lookbacks=(2, 4), vol_window=4, long_only=True)
    closes = zigzag(6, up=0.99, down=1.004)
    assert all(o == [] for o in feed(s, "EURUSD", closes))  # flat target, flat position
    s2 = TrendVolTarget(symbols=["EURUSD"], lookbacks=(2, 4), vol_window=4, long_only=True)
    out = feed(s2, "EURUSD", closes, pos=D(1000))  # holding long -> sell it all, never go short
    [o] = out[4]
    assert (o.side, o.qty) == (Side.SELL, D(1000))


def test_rebalance_buffer_and_flip() -> None:
    s = TrendVolTarget(symbols=["EURUSD"], lookbacks=(2, 4), vol_window=4, rebalance_buffer=0.2)
    closes = zigzag(5)
    for b in bars("EURUSD", closes[:4], step=DAY):
        s.on_bar(b, PortfolioView(b.end_ts))
    last = bars("EURUSD", closes, step=DAY)[4]
    s2 = pickle.loads(pickle.dumps(s))  # picklable mid-run, state included
    [o] = s.on_bar(last, PortfolioView(last.end_ts))
    tgt = o.qty
    # within 20% of target: no order; outside: trade the difference; short -> buy through zero
    assert s2.on_bar(last, PortfolioView(last.end_ts, {"EURUSD": tgt * D("0.85")})) == []  # dup bar ignored
    s3 = pickle.loads(pickle.dumps(s2))
    s3._last_end.clear()
    s3._closes["EURUSD"].pop()
    assert s3.on_bar(last, PortfolioView(last.end_ts, {"EURUSD": tgt * D("0.85")})) == []
    s3._last_end.clear()
    s3._closes["EURUSD"].pop()
    close, opn = s3.on_bar(last, PortfolioView(last.end_ts, {"EURUSD": -tgt}))
    # flip = close (reducing: never blocked by entry guards / order cap) then open
    assert (close.side, close.qty) == (Side.BUY, tgt) and (opn.side, opn.qty) == (Side.BUY, tgt)


def test_ignores_other_symbols_and_warm_up_primes() -> None:
    s = TrendVolTarget(symbols=["EURUSD"], lookbacks=(2, 4), vol_window=4)
    hist = bars("EURUSD", zigzag(5), step=DAY)
    s.warm_up([*hist, *bars("GBPUSD", zigzag(5), step=DAY)])
    assert s.target("EURUSD") is not None
    nxt = bars("EURUSD", zigzag(6), step=DAY)[5]
    assert s.on_bar(nxt, PortfolioView(nxt.end_ts)) != []
    assert s.on_bar(bars("GBPUSD", zigzag(6), step=DAY)[5], PortfolioView(0)) == []


def fx_app(**bt):
    return app_config(
        risk={"symbols": {"EURUSD": {"asset_class": "fx"}}},
        instruments={"EURUSD": {"venue": "oanda", "venue_symbol": "EUR_USD", "base_asset": "EUR",
                                "quote_ccy": "USD"}},
        feeds={"fx": {}},
        backtest={"allow_short": True, "enforce_cash": False, "max_fill_wait_s": 4 * DAY, **bt})


def weekday(ts: float) -> int:
    return int((ts // DAY) + 3) % 7  # Mon=0; epoch day 0 (1970-01-01) was a Thursday


def daily(symbol: str, closes: list[str]) -> list[Bar]:
    """One bar per weekday (Mon-Fri) like the H.10 data: weekends are gaps the broker waits across."""
    out, t = [], T0 + 4 * DAY  # 2026-01-05, a Monday
    for c in closes:
        while weekday(t) in (5, 6):
            t += DAY
        x = D(c)
        out.append(Bar(symbol, t, t + DAY, x, x, x, x))
        t += DAY
    return out


async def test_backtest_goes_long_then_short_through_gate() -> None:
    up = zigzag(40)
    down = zigzag(60, start=float(up[-1]), up=0.99, down=1.003)
    data = {"EURUSD": daily("EURUSD", [*up, *down])}
    f = functools.partial(TrendVolTarget, symbols=["EURUSD"], capital="100000", lookbacks=(5, 10),
                          vol_window=10, max_notional="50000")
    res = await run_backtest(fx_app(slippage_bps="1"), f, data)
    assert res.halted is None
    assert all(r.status is ExecStatus.FILLED for r in res.reports), res.metrics.rejects_by_reason
    pos, lo, hi = D(0), D(0), D(0)
    for fl in res.fills:
        pos += fl.side.sign * fl.qty
        lo, hi = min(lo, pos), max(hi, pos)
        assert abs(pos) * fl.price <= D("50000") * D("1.01")  # cap holds (+ slippage)
    assert hi > 0 and lo < 0  # it was long in the up leg and short in the down leg
    assert pos < 0
    # weekend: an order sent at Friday's close (Saturday 00:00) fills at Monday's price
    bars_by_start = {b.start_ts: b for b in data["EURUSD"]}
    weekend = [fl for fl in res.fills if weekday(fl.ts) == 5]
    assert weekend
    for fl in weekend:
        monday = bars_by_start[(fl.ts // DAY + 2) * DAY]
        slip = D(1) + (D("0.0001") if fl.side is Side.BUY else D("-0.0001"))
        assert fl.price == monday.open * slip


async def test_backtest_gate_rejects_beyond_limits() -> None:
    """The risk gate, not the strategy, is the last word: a tight gate cap rejects oversize orders."""
    data = {"EURUSD": daily("EURUSD", zigzag(40))}
    f = functools.partial(TrendVolTarget, symbols=["EURUSD"], lookbacks=(5, 10), vol_window=10)
    app = fx_app()
    app = app.model_copy(update={"risk": app.risk.model_copy(update={"max_order_notional": D(10)})})
    res = await run_backtest(app, f, data)
    assert res.fills == [] and res.metrics.rejected > 0
    assert all(k.startswith("risk:") for k in res.metrics.rejects_by_reason)


# ---- risk-per-trade sizing with a protective trailing stop -----------------------------------
@pytest.mark.parametrize("kw", [{"risk_per_trade": 0}, {"risk_per_trade": 0.06}, {"stop_vol_mult": 0},
                                {"reentry_bars": -1}])
def test_risk_params_validated(kw: dict) -> None:
    with pytest.raises(ValueError):
        TrendVolTarget(**kw)


def _risk(**kw) -> TrendVolTarget:
    base = dict(symbols=["EURUSD"], capital="100000", lookbacks=(2, 4), vol_window=4, bars_per_year=260,
                rebalance_buffer=0.0, risk_per_trade=0.005, stop_vol_mult=3.0, reentry_bars=3)
    return TrendVolTarget(**{**base, **kw})


def _bar(i: int, close: str, low: str | None = None, high: str | None = None) -> Bar:
    c = D(close)
    return Bar("EURUSD", T0 + (i - 1) * DAY, T0 + i * DAY, c, D(high or close), D(low or close), c)


def test_risk_sizing_loses_risk_per_trade_at_the_stop() -> None:
    s = _risk()
    closes = zigzag(5)
    out = feed(s, "EURUSD", closes)
    [o] = out[4]
    vol = realized_vol(ds(closes[:5]), 4, 260)
    stop_pct = 3.0 * vol / math.sqrt(260)
    px = float(closes[4])
    assert abs(float(o.qty) - 100000 * 0.005 / stop_pct / px) <= 1
    d, level = s.stops["EURUSD"]
    assert d == 1
    loss_at_stop = float(o.qty) * (px - float(level))
    assert loss_at_stop == pytest.approx(500, rel=0.01)  # 0.5% of capital


def test_stop_hit_exits_trails_and_blocks_reentry_until_flip_or_timeout() -> None:
    s = _risk()
    closes = zigzag(5)
    for b in bars("EURUSD", closes, step=DAY):
        s.on_bar(b, PortfolioView(b.end_ts))
    _, level0 = s.stops["EURUSD"]
    pos = D(10000)
    # price rises: the stop trails up, never down
    up = f"{float(closes[-1]) * 1.02:.6f}"
    s.on_bar(_bar(6, up), PortfolioView(0, {"EURUSD": pos}))
    _, level1 = s.stops["EURUSD"]
    assert level1 > level0
    s.on_bar(_bar(7, f"{float(up) * 1.005:.6f}"), PortfolioView(0, {"EURUSD": pos}))
    lv = s.stops["EURUSD"][1]
    # a bar whose LOW touches the stop (close above it) -> sell everything
    c8 = f"{float(up) * 1.003:.6f}"
    [o] = s.on_bar(_bar(8, c8, low=str(lv - D("0.0001"))), PortfolioView(0, {"EURUSD": pos}))
    assert (o.side, o.qty) == (Side.SELL, pos) and "EURUSD" not in s.stops
    # still long signal, flat: no re-entry for reentry_bars (3) bars
    c = float(c8)
    for i in (9, 10):
        c *= 1.004
        assert s.on_bar(_bar(i, f"{c:.6f}"), PortfolioView(0)) == []
    c *= 1.004
    [o2] = s.on_bar(_bar(11, f"{c:.6f}"), PortfolioView(0))
    assert o2.side is Side.BUY and s.stops["EURUSD"][0] == 1


def test_failed_stop_exit_is_retried() -> None:
    s = _risk()
    for b in bars("EURUSD", zigzag(5), step=DAY):
        s.on_bar(b, PortfolioView(b.end_ts))
    lv = s.stops["EURUSD"][1]
    pos = D(5000)
    [o] = s.on_bar(_bar(6, str(lv - D("0.001"))), PortfolioView(0, {"EURUSD": pos}))
    assert o.side is Side.SELL
    nxt = s.on_bar(_bar(7, "103"), PortfolioView(0, {"EURUSD": pos}))  # exit rejected; still long signal
    assert [(x.side, x.qty) for x in nxt] == [(Side.SELL, pos)]


def test_short_stop_uses_bar_high() -> None:
    s = _risk()
    closes = zigzag(5, up=0.99, down=1.004)
    for b in bars("EURUSD", closes, step=DAY):
        s.on_bar(b, PortfolioView(b.end_ts))
    d, lv = s.stops["EURUSD"]
    assert d == -1 and lv > D(closes[-1])
    c = f"{float(closes[-1]) * 0.999:.6f}"
    [o] = s.on_bar(_bar(6, c, high=str(lv)), PortfolioView(0, {"EURUSD": D(-3000)}))
    assert (o.side, o.qty) == (Side.BUY, D(3000))


def test_risk_mode_picklable() -> None:
    s = _risk()
    for b in bars("EURUSD", zigzag(5), step=DAY):
        s.on_bar(b, PortfolioView(b.end_ts))
    s2 = pickle.loads(pickle.dumps(s))
    assert s2.stops == s.stops
