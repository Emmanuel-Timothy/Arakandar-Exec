try:
    import numba  # research-only dependency
except ImportError:
    import pytest; pytest.skip("numba not installed", allow_module_level=True)
import numpy as np, pandas as pd
from switcher import Book, conditions, play, seq, signals
def path(n=1500, seed=0): return pd.Series(1 + np.cumsum(np.random.default_rng(seed).normal(0, .004, n)) * .2 + .5, index=pd.bdate_range("2000-01-03", periods=n))
def test_conditions_and_signals_never_use_later_prices():
    p = path(); a, b = conditions(p), conditions(p[:1000])
    for k in a: assert np.array_equal(a[k][:1000], b[k])
    f = lambda s: [tuple(np.nan_to_num(x)) for x in sorted(s) if x[1] < 1000]
    assert f(signals(p)) == f(signals(p[:1000])) and {x[0] for x in signals(p)} == {0, 1, 2, 3}
def test_play_target_stop_and_costs():
    z = np.zeros(5); d = np.arange(5.)
    assert play(np.array([10, 10, 11, 12, 12.]), d, z, z, 0, 1, 9., 12., 0., 50, 0.) == (3, 2., 2.)
    assert play(np.array([10, 10, 8.5, 12, 12.]), d, z, z, 0, 1, 9., 12., 0., 50, 0.)[:2] == (2, -1.5)          # gap costs more than 1 R
    x, g, r = play(np.array([10, 10, 11, 12, 12.]), d, z + .365, z, 0, 1, 9., 12., 0., 50, .01); assert abs(r - (2 - .1 - .02)) < 1e-9
def test_trailing_stop():
    x, g, _ = play(np.array([10, 10, 13, 11.5, 9.]), np.arange(5.), np.zeros(5), np.zeros(5), 0, 1, 9., 0., 1., 50, 0.); assert (x, g) == (3, 1.5)
def test_one_position_per_pair():
    a = lambda *x: np.array(x, np.int64); assert seq(a(0, 0, 0, 1), a(1, 3, 9, 2), a(5, 6, 12, 4), np.ones(4, bool)).tolist() == [True, False, True, True]
def test_learning_uses_only_trades_closed_before_the_year():
    n = 80; t = pd.to_datetime(["2005-06-01"] * 40 + ["2010-06-01"] * 40)
    e = pd.DataFrame(dict(pair=0, st=[0] * 40 + [1] * 40, i=range(n), x=range(1, n + 1), t=t, tx=t, side=1, g=1., r=1.)); B = Book(e, 2009); M = B.learn(np.zeros(n, np.int64), 1)
    assert M[:, 0].tolist() == [0, 0]
    e.loc[:39, "r"] = -1.; assert Book(e, 2009).learn(np.zeros(n, np.int64), 1)[:, 0].tolist() == [-1, -1]
