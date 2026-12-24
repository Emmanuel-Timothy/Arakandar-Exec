"""Hand-checked paths for ea_sim.run: python -m pytest research/fx_ideas/test_ea_sim.py"""
import numpy as np, pytest
pytest.importorskip("numba")
from ea_sim import run
M = 60_000; H0 = 1_600_041_600_000  # Monday 2020-09-14 00:00 UTC
def go(path, bal=60.0, spread=0.0, **k):
    t = np.array([H0 + int(m * M) for m, _ in path]); p = np.array([x for _, x in path], float)
    d = dict(mult=1.3, step=50.0, tp=100.0, ts=80.0, tstep=50.0, tp_pct=0.05, max_op=20, ml=0.0) | k
    return run(t, p, p + spread, -1.0, M, 0, t[-1] + 1, 1e-5, 1e5, bal, 0.01, d["mult"], d["step"], d["tp"], d["ts"], d["tstep"], d["tp_pct"], d["max_op"], 0.0, 0.0, 100.0, np.full(3, np.nan), d["ml"])
UP = [(0, 1.1), (.5, 1.1001)]          # up candle -> buy at the next candle's first tick
def test_take_profit():
    r = go(UP + [(1, 1.1), (1.5, 1.1010)]); assert abs(r[0] - 61.0) < 1e-6 and r[3:5] == (1, 1)
def test_trailing_locks_50_points():
    r = go(UP + [(1, 1.1), (1.2, 1.10085), (1.5, 1.10049)]); assert abs(r[0] - 60.49) < 1e-6
def test_sell_after_down_candle():
    r = go([(0, 1.1), (.5, 1.0999), (1, 1.1), (1.5, 1.0990)]); assert abs(r[0] - 61.0) < 1e-6
def test_grid_lots_and_spacing():
    # adds only at candle starts and only 50 points under the newest entry; lots .01 .01 .02
    r = go(UP + [(1, 1.1), (1.5, 1.099), (2, 1.0996), (3, 1.0995), (4, 1.0990), (4.5, 1.0990)]); assert r[5] == 3 and r[6] == 0.02
    assert abs(r[0] - (60 - 1.0 - 0.5)) < 1e-6
def test_spread_paid():
    r = go(UP + [(1, 1.1), (1.5, 1.1)], spread=0.00012); assert abs(r[0] - 59.88) < 1e-6
def test_stop_out_ruins():
    # one 0.01 lot: margin $11, stop-out at equity $5.5 -> 545+ pips
    r = go(UP + [(1, 1.1), (1.5, 1.0450)], max_op=1); assert r[1] > 0 and r[7] == 1 and abs(r[0] - 5.0) < 1e-6
def test_order_refused_without_margin():
    r = go(UP + [(1, 1.1), (2, 1.0995), (2.5, 1.0995)], bal=12.0); assert r[5] == 1 and r[8] == 1
