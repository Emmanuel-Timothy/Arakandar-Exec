try:
    import numba  # research-only dependency
except ImportError:
    import pytest; pytest.skip("numba not installed", allow_module_level=True)
import numpy as np, pandas as pd
from engine import walk, zigzag, bars
def W(o, h, l, side, stop, tgt, limit=np.nan, hold=99, spread=0.0, slip=0.0):
    n = len(o); f = lambda x: np.array([x], float)
    return [x[0] for x in walk(*(np.array(v, float) for v in (o, h, l)), np.zeros(n, np.int64), np.zeros(n), np.array([0]), np.array([side]), f(limit), np.array([n]), f(np.nan), f(stop), f(tgt), np.array([hold]), spread, slip, np.zeros(1), np.zeros(1), False)]
def test_target_and_stop_first():
    assert W([10, 10], [10, 12], [10, 10], 1, 9, 11)[3:] == [1, 1, 2]
    assert W([10, 10], [10, 12], [10, 8], 1, 9, 11)[3:] == [-1, -1, 1]       # both in one minute: stop
def test_gap_through_stop(): assert W([10, 7], [10, 7], [10, 7], 1, 9, 11)[3] == -3
def test_short(): assert W([10, 10], [10, 10], [10, 8], -1, 11, 9)[3:] == [1, 1, 2]
def test_limit():
    r = W([10, 9.5, 9.5, 10], [10, 9.6, 9.6, 11], [10, 9, 9.5, 9.6], 1, 8, 10.5, limit=9.2); assert abs(r[2] - 9.2) < 1e-9 and abs(r[3] - 1.3) < 1e-9
def test_spread_total():
    r = W([10, 10], [10, 12], [10, 10], 1, 9, 11, spread=.2); assert abs(r[4] - (1.1 - .2)) < 1e-9   # target needs bid touch; full spread once
def test_zigzag_is_causal():
    rng = np.random.default_rng(0); c = 100 + np.cumsum(rng.normal(size=500)); h, l, a = c + .3, c - .3, np.ones(500)
    f = zigzag(h, l, c, a, 3.0); p = zigzag(h[:300], l[:300], c[:300], a[:300], 3.0)
    assert all(np.array_equal(x[:300], y, equal_nan=True) for x, y in zip(f, p))
def test_bar_end_is_next_minute():
    m = pd.DataFrame(dict(open=1., high=1., low=1., close=1.), index=pd.date_range("2020-01-06", periods=60, freq="1min")); assert list(bars(m, 15).end) == [15, 30, 45, 60]
def test_limit_order_pulled_when_swing_extreme_passes():
    f = lambda x: np.array([x], float); o = np.array([10, 11, 9.]); r = walk(o, o, o, np.zeros(3, np.int64), np.zeros(3), np.array([0]), np.array([1]), f(9), np.array([3]), f(10.5), f(8), f(12), np.array([9]), 0., 0., np.zeros(1), np.zeros(1), False)
    assert r[0][0] == -1
