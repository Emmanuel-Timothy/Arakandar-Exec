"""RangeCombo: entries, each switch, exits, daily bars built from hourly ones, legs, restart, and full backtests through the
real executor + risk gate."""
from __future__ import annotations

import functools
import math
import pickle
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from fluyt.backtest.engine import run_backtest
from fluyt.config import load_config
from fluyt.execution.executor import ExecStatus
from fluyt.models import Side
from fluyt.strategies import RangeCombo
from fluyt.strategies.range_combo import near_fib
from fluyt.strategy import Bar, OrderIntent, PortfolioView
from tests.fixtures.config import app_config, bars

D = Decimal
DAY, HOUR = 86400.0, 3600.0
MON = 1_767_571_200.0  # 2026-01-05 00:00 UTC, a Monday
SYM = "EURGBP"


def wave(n: int, mid: float = 0.86, amp: float = 0.001) -> list[float]:
    return [mid + (amp if i % 2 else -amp) for i in range(n)]


def mk(**kw: Any) -> RangeCombo:
    return RangeCombo(**{"symbol": SYM, "window": 10, "lot": "1", "max_hold_days": 15, **kw})


class Sim:
    """Feeds daily closes and applies every intent as a fill at that close."""

    def __init__(self, s: RangeCombo) -> None:
        self.s, self.pos, self.i, self.log = s, D(0), 0, []  # type: ignore[var-annotated]

    def day(self, *closes: float) -> list[OrderIntent]:
        out: list[OrderIntent] = []
        for c in closes:
            t, p = MON + self.i * DAY, D(repr(round(c, 6)))
            self.i += 1
            out = self.s.on_bar(Bar(SYM, t, t + DAY, p, p, p, p), PortfolioView(t + DAY, {SYM: self.pos} if self.pos else {}))
            for o in out:
                self.pos += o.side.sign * o.qty
                self.log.append((self.i, o))
        return out


def entered(**kw: Any) -> Sim:
    """Long after a drop to 0.855 (mean about 0.8595)."""
    sim = Sim(mk(**kw))
    assert sim.day(*wave(12)) == []
    [o] = sim.day(0.855)
    assert o.side is Side.BUY and sim.pos > 0
    return sim


def test_entry_size_stop_and_target() -> None:
    sim = entered()
    xs = [*wave(12)[-9:], 0.855]
    m = sum(xs) / 10
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / 9)
    p = sim.s.plan
    assert p is not None and p.target == pytest.approx(m) and p.stop == pytest.approx(0.855 - 3 * sd)
    # 0.5% of 10,000 = 50 lost at the stop
    assert float(sim.pos) * (0.855 - p.stop) == pytest.approx(50, rel=0.001)


def test_short_side_mirrors() -> None:
    sim = Sim(mk())
    sim.day(*wave(12))
    [o] = sim.day(0.865)
    assert o.side is Side.SELL
    [x] = sim.day(0.8590)
    assert x.side is Side.BUY and "target" in x.tag and sim.pos == 0


def test_exits_target_stop_time() -> None:
    a = entered()
    assert a.day(0.857) == []
    [o] = a.day(0.8600)
    assert o.side is Side.SELL and "target" in o.tag and a.pos == 0
    b = entered()
    assert b.s.plan is not None
    [o] = b.day(b.s.plan.stop - 0.0001)
    assert "stop" in o.tag and b.pos == 0
    c = entered(max_hold_days=5)
    assert c.day(0.856, 0.856, 0.856, 0.856) == []
    [o] = c.day(0.856)
    assert "time limit" in o.tag


def test_one_position_and_never_adds() -> None:
    sim = entered(stop_sd=50.0)
    qty = sim.pos
    sim.day(0.850, 0.845, 0.840)  # the EA would average down here
    assert sim.pos == qty and len(sim.log) == 1


def test_no_reentry_until_a_new_crossing() -> None:
    sim = entered()
    assert sim.s.plan is not None
    sim.day(sim.s.plan.stop - 0.001)
    assert sim.pos == 0
    n = len(sim.log)
    sim.day(0.8400)  # may still be far below the mean, but only a fresh crossing counts
    assert len(sim.log) in (n, n + 1)
    if len(sim.log) == n + 1:  # then z must have come back inside in between
        pytest.fail("re-entered without a new crossing")


def test_reversal_waits_for_the_turn_and_follows_the_extreme() -> None:
    sim = Sim(mk(reversal=True, reversal_sd=1.0))
    sim.day(*wave(12))
    assert sim.day(0.855) == [] and sim.day(0.853) == []  # falling: no trade yet
    assert sim.day(0.8531) == []  # too small a turn
    [o] = sim.day(0.8565)
    assert o.side is Side.BUY
    late = Sim(mk(reversal=True))
    late.day(*wave(12), 0.855)
    assert late.day(0.8600) == []  # jumped past the mean: nothing left to earn


def test_fib_filter() -> None:
    assert near_fib([1.0, 2.0, 1.5], 0.01) and near_fib([2.0, 1.0, 1.38], 0.01) and near_fib([1.0, 2.0, 1.62], 0.01)
    assert not near_fib([1.0, 2.0, 1.3], 0.05) and not near_fib([1.0, 1.0], 0.05)
    hist = [0.80, 0.90, *wave(12)]
    ok = Sim(mk(fib=True, fib_window=15))
    ok.day(*hist)
    assert ok.day(0.8500) != []  # 50% of 0.80..0.90
    no = Sim(mk(fib=True, fib_window=15))
    no.day(*hist)
    assert no.day(0.8300) == []  # 30%
    short = Sim(mk(fib=True, fib_window=100))
    short.day(*hist)
    assert short.day(0.8500) == []  # not enough history to judge


def test_trailing_locks_half_then_steps_up_and_never_loosens() -> None:
    sim = entered(trailing=True)
    p = sim.s.plan
    assert p is not None
    e, d = p.entry, p.dist
    assert sim.day(e + 0.85 * d) == [] and p.stop == pytest.approx(e + 0.5 * d)
    assert sim.day(e + 1.4 * d) == [] and p.stop == pytest.approx(e + 1.0 * d)  # target dropped, winner runs
    assert sim.day(e + 1.1 * d) == [] and p.stop == pytest.approx(e + 1.0 * d)
    [o] = sim.day(e + 0.95 * d)
    assert "trailing stop" in o.tag


def test_take_profit() -> None:
    sim = entered(take_profit_pct=0.001)  # 10 USD of 10,000
    need = 10 / float(sim.pos)
    assert sim.day(0.855 + need * 0.9) == []
    [o] = sim.day(0.855 + need * 1.05)
    assert "profit target" in o.tag


def test_too_small_account_does_not_trade() -> None:
    sim = Sim(mk(capital="60", lot="1000"))
    sim.day(*wave(12), 0.855)
    assert sim.log == []


def test_rejected_entry_is_not_chased_and_exit_is_retried() -> None:
    s = mk()
    sim = Sim(s)
    sim.day(*wave(12), 0.855)
    sim.pos = D(0)  # the gate refused it
    assert sim.day(0.8551) == [] and s.plan is None
    e = entered()
    assert e.s.plan is not None
    pos = e.pos
    e.day(e.s.plan.stop - 0.001)
    e.pos = pos  # the exit did not go through
    [o] = e.day(0.8580)  # price is back above the stop: still exits
    assert o.side is Side.SELL and o.qty == pos


def test_restart_with_open_position_sets_a_stop_or_closes() -> None:
    s = mk()
    s.warm_up([Bar(SYM, MON + i * DAY, MON + (i + 1) * DAY, *[D(repr(c))] * 4) for i, c in enumerate([*wave(12), 0.856])])
    t = MON + 20 * DAY
    b = Bar(SYM, t, t + DAY, *[D("0.8562")] * 4)
    assert s.on_bar(b, PortfolioView(t + DAY, {SYM: D(1000)})) == []
    assert s.plan is not None and s.plan.stop < 0.8562 < s.plan.target
    blind = mk()
    [o] = blind.on_bar(b, PortfolioView(t + DAY, {SYM: D(-1000)}))
    assert o.side is Side.BUY and o.qty == 1000


def hourly(sym: str, start: float, closes: list[float]) -> list[Bar]:
    return [Bar(sym, start + i * HOUR, start + (i + 1) * HOUR, *[D(repr(c))] * 4) for i, c in enumerate(closes)]


def test_hourly_bars_make_days_ending_20_utc_and_weekend_joins_monday() -> None:
    s = mk()
    fri = MON + 4 * DAY
    s.warm_up(hourly(SYM, fri + 18 * HOUR, [1.0, 1.1, 1.2, 1.3]))  # 19:00 .. 22:00 closes
    assert list(s._closes) == [1.1]  # 20:00 close; 21:00 and 22:00 belong to Monday
    s.warm_up(hourly(SYM, fri + 2 * DAY + 21 * HOUR, [1.4, 1.5]))  # Sunday evening
    assert list(s._closes) == [1.1]
    s.warm_up(hourly(SYM, fri + 3 * DAY + 18 * HOUR, [1.6, 1.7, 1.8]))
    assert list(s._closes) == [1.1, 1.7]
    s.warm_up(hourly(SYM, fri + 4 * DAY + 10 * HOUR, [1.9]))  # Tuesday, then no 20:00 bar at all
    s.warm_up(hourly(SYM, fri + 5 * DAY + 10 * HOUR, [2.0]))
    assert list(s._closes) == [1.1, 1.7, 1.9]


def test_legs_give_the_pair_price_and_order_goes_to_the_pair() -> None:
    legs, own = mk(legs=["EURUSD", "GBPUSD"]), mk()
    assert legs.symbols == ("EURUSD", "GBPUSD")
    got: list[OrderIntent] = []
    want: list[OrderIntent] = []
    for i, c in enumerate([*wave(12), 0.855]):
        t, gbp = MON + i * DAY, 1.25 + 0.01 * i  # the pound drifts: EURGBP in USD would trend, the ratio does not
        v = PortfolioView(t + DAY)
        a = Bar("EURUSD", t, t + DAY, *[D(repr(c * gbp))] * 4)
        b = Bar("GBPUSD", t, t + DAY, *[D(repr(gbp))] * 4)
        assert legs.on_bar(a, v) == []  # one leg is not a price
        got += legs.on_bar(b, v)
        assert legs.on_bar(b, v) == []  # duplicate
        want += own.on_bar(Bar(SYM, t, t + DAY, *[D(repr(c))] * 4), v)
    assert len(got) == len(want) == 1 and got[0].symbol == SYM and got[0].side is Side.BUY
    # sized in USD: units x EURUSD, against units x EURGBP
    assert float(got[0].qty) * 0.855 * 1.37 == pytest.approx(float(want[0].qty) * 0.855, rel=1e-3)


@pytest.mark.parametrize("kw", [
    {"symbol": ""}, {"legs": ["EURUSD"]}, {"legs": ["EURUSD", "EURUSD"]}, {"legs": [SYM, "GBPUSD"]}, {"capital": "0"}, {"lot": "0"},
    {"max_notional": "-1"}, {"window": 4}, {"window": True}, {"risk_per_trade": 0.03}, {"risk_per_trade": 0}, {"entry_z": 0},
    {"stop_sd": float("nan")}, {"max_hold_days": 0}, {"fib": 1}, {"fib_tol": 0.6}, {"take_profit_pct": 0}, {"day_end_hour_utc": 24}])
def test_bad_params(kw: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        RangeCombo(**kw)


def test_pickles_mid_trade() -> None:
    s = pickle.loads(pickle.dumps(entered().s))
    assert s.plan is not None and s.plan.side == 1


ALL = {"fib": True, "fib_window": 40, "fib_tol": 0.5, "reversal": True, "trailing": True, "take_profit_pct": 0.004}


@pytest.mark.parametrize("kw", [{}, ALL])
async def test_backtest_through_executor_and_gate(kw: dict[str, Any]) -> None:
    closes = [f"{0.86 + 0.01 * math.sin(i / 9) + 0.004 * math.sin(i / 2.3) + (0.012 if i % 97 > 90 else 0):.5f}" for i in range(600)]
    app = app_config(backtest={"allow_short": True, "enforce_cash": False, "slippage_bps": 1, "max_fill_wait_s": 4 * DAY},
                     risk={"symbols": {SYM: {"asset_class": "fx"}}},
                     instruments={SYM: {"venue": "oanda", "venue_symbol": "EUR_GBP", "base_asset": "EUR", "quote_ccy": "USD", "hours": "fx"}})
    r = await run_backtest(app, functools.partial(RangeCombo, symbol=SYM, window=20, lot="1", entry_z=1.7, **kw), {SYM: bars(SYM, closes, step=DAY)})
    assert r.halted is None and len(r.fills) >= 4 and all(x.status is ExecStatus.FILLED for x in r.reports)
    pos = D(0)
    for f in r.fills:  # flat -> one position -> flat, never added to
        new = pos + f.side.sign * f.qty
        assert (pos == 0) != (new == 0)
        pos = new


def test_example_configs_build_it_and_leave_it_off() -> None:
    cfg = Path(__file__).resolve().parents[2] / "config"
    for name, syms in (("fluyt.mt5.example.yaml", ("EURUSD", "GBPUSD")), ("fluyt.fx-backtest.yaml", (SYM,))):
        c = load_config(cfg / name, env={}).strategies["eurgbp_range"]
        s = c.factory()()
        assert isinstance(s, RangeCombo) and s.symbols == syms and not c.enabled
        assert not (s.fib or s.reversal or s.trailing or s.take_profit_pct)
