"""HourlyBreakout: hourly aggregation, channel excludes the current hour, EMA filter, stop sizing and
caps, stop and time exits, shorts on/off, restart adoption, and backtests through the real gate."""
from __future__ import annotations

import functools
import pickle
from decimal import Decimal

import pytest

from fluyt.backtest.engine import run_backtest
from fluyt.execution.executor import ExecStatus
from fluyt.models import Side
from fluyt.strategies import HourlyBreakout
from fluyt.strategies.hourly_breakout import _Hourly
from fluyt.strategy import PortfolioView
from fluyt.strategy.base import ZERO, Bar
from tests.fixtures.config import T0, app_config, bars

D = Decimal
H = 3600.0


def small(**kw) -> HourlyBreakout:
    p = {"symbols": ["BTCUSD"], "capital": "10000", "channel_hours": 4, "atr_hours": 2, "ema_hours": 2,
         "stop_atr": 2.0, "risk_per_trade": 0.01, "max_notional_per_trade": 1.0, "max_total_notional": 1.5,
         "lot": "0.0001", "min_notional": "0", **kw}
    return HourlyBreakout(**p)


def bar(i: int, o: str, h: str, lo: str, c: str, step: float = H, sym: str = "BTCUSD") -> Bar:
    return Bar(sym, T0 + i * step, T0 + (i + 1) * step, D(o), D(h), D(lo), D(c))


def flat(n: int, px: str = "100", rng: str = "1") -> list[Bar]:
    p, r = D(px), D(rng)
    return [bar(i, str(p), str(p + r), str(p - r), str(p)) for i in range(n)]


def run(s: HourlyBreakout, bs: list[Bar], pos: Decimal = ZERO) -> list[list]:
    return [s.on_bar(b, PortfolioView(b.end_ts, {b.symbol: pos} if pos else {})) for b in bs]


def test_hourly_aggregates_subhour_bars_and_ignores_duplicates() -> None:
    h = _Hourly(channel=2, ema_n=2, atr_n=2)
    q = 900.0
    for i, (hi, lo, c) in enumerate([("101", "99", "100"), ("103", "100", "102"), ("102", "98", "99"),
                                     ("100", "97", "98")]):
        assert h.add(Bar("X", T0 + i * q, T0 + (i + 1) * q, D("100"), D(hi), D(lo), D(c)))
    assert h.count == 1 and list(h.highs) == [D("103")] and list(h.lows) == [D("97")] and h.prev_close == D("98")
    assert not h.add(Bar("X", T0 + 3 * q, T0 + 4 * q, D(1), D(1), D(1), D(1)))  # duplicate
    assert h.atr == 6.0 and h.ema == 98.0


def test_no_signal_before_warmup_then_long_breakout_sized_from_stop() -> None:
    s = small()
    assert all(o == [] for o in run(s, flat(4)))  # 4 hours: channel fills only after these close
    out = s.on_bar(bar(4, "100", "106", "100", "105"), PortfolioView(T0, {}))
    # channel high 101 (current hour excluded), close 105 > EMA; ATR 2 -> stop dist 4
    # risk 1% x 10000 / stop dist 4 = 25 units (notional 2625, under the 1x cap)
    assert len(out) == 1 and out[0].side is Side.BUY and out[0].qty == D("25")
    assert "stop=101" in out[0].tag


def test_per_trade_notional_cap() -> None:
    s = small(max_notional_per_trade=0.2)
    run(s, flat(4))
    out = s.on_bar(bar(4, "100", "106", "100", "105"), PortfolioView(T0, {}))
    assert out[0].qty == D("19.0476")  # 25 units wanted, capped at 2000 / 105


def test_channel_excludes_current_hour() -> None:
    s = small()
    run(s, flat(4))
    # high of the current bar is far above, but close 100.5 < channel high 101: no entry
    assert s.on_bar(bar(4, "100", "120", "100", "100.5"), PortfolioView(T0, {})) == []


def test_short_breakout_below_ema_and_shorts_can_be_disabled() -> None:
    for allow, n in ((True, 1), (False, 0)):
        s = small(allow_short=allow)
        run(s, flat(4))
        out = s.on_bar(bar(4, "100", "100", "94", "95"), PortfolioView(T0, {}))
        assert len(out) == n
        if n:
            assert out[0].side is Side.SELL and "stop=99" in out[0].tag


def test_ema_filter_blocks_long_below_ema() -> None:
    s = small(ema_hours=50, channel_hours=4)
    bs = [bar(i, "200", "201", "199", "200") for i in range(46)] + \
         [bar(46 + i, "100", "101", "99", "100") for i in range(4)]
    run(s, bs)
    assert s.on_bar(bar(50, "100", "106", "100", "105"), PortfolioView(T0, {})) == []  # EMA ~ 190


def test_stop_exit_on_close_and_hold_inside() -> None:
    s = small()
    run(s, flat(4))
    e = s.on_bar(bar(4, "100", "106", "100", "105"), PortfolioView(T0, {}))[0]
    pos = e.qty
    assert run(s, [bar(5, "105", "106", "101.5", "102")], pos) == [[]]  # low pierced, close above stop 101
    out = run(s, [bar(6, "102", "102", "100", "100.9")], pos)[0]
    assert len(out) == 1 and out[0].side is Side.SELL and out[0].qty == pos and "exit=stop" in out[0].tag


def test_time_exit() -> None:
    s = small(max_hold_hours=2)
    run(s, flat(4))
    pos = s.on_bar(bar(4, "100", "106", "100", "105"), PortfolioView(T0, {}))[0].qty
    assert run(s, [bar(5, "105", "106", "104", "105")], pos) == [[]]
    out = run(s, [bar(6, "105", "106", "104", "105")], pos)[0]
    assert "exit=time" in out[0].tag and out[0].qty == pos


def test_rejected_entry_clears_state_and_retries() -> None:
    s = small()
    run(s, flat(4))
    assert s.on_bar(bar(4, "100", "106", "100", "105"), PortfolioView(T0, {}))
    out = s.on_bar(bar(5, "105", "108", "104", "108"), PortfolioView(T0, {}))  # still flat: try again
    assert out and out[0].side is Side.BUY


def test_restart_adopts_open_position_with_new_stop() -> None:
    s = small()
    run(s, flat(4))
    out = s.on_bar(bar(4, "100", "101", "99", "100"), PortfolioView(T0, {"BTCUSD": D("-3")}))
    assert out == []  # adopted short, stop 100 + 2 x ATR above
    out = s.on_bar(bar(5, "100", "106", "100", "105"), PortfolioView(T0, {"BTCUSD": D("-3")}))
    assert out[0].side is Side.BUY and out[0].qty == D("3") and "exit=stop" in out[0].tag


def test_total_notional_cap_across_symbols() -> None:
    s = small(symbols=["BTCUSD", "ETHUSD"], lot={"BTCUSD": "0.0001", "ETHUSD": "0.0001"})
    for b in flat(4):
        s.on_bar(b, PortfolioView(b.end_ts, {}))
        s.on_bar(Bar("ETHUSD", b.start_ts, b.end_ts, b.open, b.high, b.low, b.close), PortfolioView(b.end_ts, {}))
    view = PortfolioView(T0, {"BTCUSD": D("140")})  # 14000 notional open at 100
    s._last_px["BTCUSD"] = D("100")
    out = s.on_bar(bar(4, "100", "106", "100", "105", sym="ETHUSD"), view)
    assert out[0].qty == D("9.5238")  # 25 wanted; room = 15000 - 14000 -> 1000 / 105


def test_runs_on_15m_bars() -> None:
    s = small()
    q = 900.0
    bs = [Bar("BTCUSD", T0 + i * q, T0 + (i + 1) * q, D(100), D(101), D(99), D(100)) for i in range(16)]
    assert all(o == [] for o in run(s, bs))
    out = s.on_bar(Bar("BTCUSD", T0 + 16 * q, T0 + 17 * q, D(100), D(106), D(100), D(105)), PortfolioView(T0, {}))
    assert out and out[0].side is Side.BUY  # intra-hour bar breaks the 4 completed hours


def test_validation_and_pickle() -> None:
    with pytest.raises(ValueError):
        small(risk_per_trade=0.05)
    with pytest.raises(ValueError):
        small(channel_hours=1)
    with pytest.raises(ValueError):
        small(lot={"ETHUSD": "1"})
    s = small()
    run(s, flat(5))
    s2 = pickle.loads(pickle.dumps(s))
    assert s2._h["BTCUSD"].count == s._h["BTCUSD"].count


def trend_path(n_up: int, n_down: int) -> list[str]:
    out, p = [], 100.0
    for i in range(n_up + n_down):
        p *= (1.004 if i % 3 else 0.997) if i < n_up else (0.996 if i % 3 else 1.003)
        out.append(f"{p:.4f}")
    return out


async def test_backtest_long_then_short_through_gate_with_funding() -> None:
    closes = ["100"] * 30 + trend_path(150, 150)
    data = {"BTCUSD": bars("BTCUSD", closes)}
    f = functools.partial(HourlyBreakout, symbols=["BTCUSD"], capital="10000", channel_hours=12,
                          atr_hours=5, ema_hours=10, stop_atr=3.0, max_hold_hours=48, lot={"BTCUSD": "0.0001"})
    app = app_config(backtest={"max_volume_participation": None, "allow_short": True, "enforce_cash": False,
                               "fee_bps": "5", "slippage_bps": "2", "funding_bps_per_8h": "1"})
    res = await run_backtest(app, f, data)
    assert res.halted is None
    assert all(r.status is ExecStatus.FILLED for r in res.reports[:-1]), res.metrics.rejects_by_reason
    pos, sides = D(0), set()
    for fl in res.fills:
        pos += fl.side.sign * fl.qty
        sides.add(1 if pos > 0 else -1 if pos < 0 else 0)
        assert abs(pos) * fl.price <= D("10000") * D("1.01")  # 1x capital per trade
    assert {1, -1} <= sides  # went long in the rise and short in the fall
    assert res.funding_paid > 0


async def test_backtest_spot_rules_refuse_shorts() -> None:
    closes = ["100"] * 30 + trend_path(0, 150)
    data = {"BTCUSD": bars("BTCUSD", closes)}
    f = functools.partial(HourlyBreakout, symbols=["BTCUSD"], channel_hours=12, atr_hours=5, ema_hours=10,
                          lot={"BTCUSD": "0.0001"})
    res = await run_backtest(app_config(backtest={"max_volume_participation": None}), f, data)
    assert res.fills == [] and any(r.status is not ExecStatus.FILLED for r in res.reports)
