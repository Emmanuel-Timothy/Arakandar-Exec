"""RangeCombo on real EURGBP prices built from ticks (2010 to June 2018): hourly bars, exits checked every hour, as it runs live.
Real backtest engine. python research/fx_ideas/combo_hourly.py"""
import functools, sys
from concurrent.futures import ProcessPoolExecutor
from decimal import Decimal as D
from combo_report import CAP, COMBOS, FULL, RISK, app, summ, swap
import pandas as pd
from engine import Market
from fluyt.backtest.engine import run_backtest_sync
from fluyt.strategies import RangeCombo
from fluyt.strategy.base import Bar

def job(a):
    name, kw, h = a; bars = []
    for t, o, hi, lo, c in zip(h.index, h.open, h.high, h.low, h.close):
        s = t.timestamp(); bars.append(Bar("EURGBP", s, s + 3600, *(D(f"{x:.6f}") for x in (o, hi, lo, c))))
    r = run_backtest_sync(app("EURGBP", FULL["EURGBP"] / 2), functools.partial(RangeCombo, symbol="EURGBP", capital=CAP, risk_per_trade=RISK, lot="0.01", **kw), {"EURGBP": bars})
    assert r.halted is None and not r.metrics.rejected; out = []
    for x, y in zip(r.fills[::2], r.fills[1::2]):
        s = x.side.sign; t0, t1 = (pd.Timestamp(v.ts, unit="s") for v in (x, y)); n = float(x.price * x.qty); g = float(s * (y.price - x.price) * x.qty)
        out.append((t0, s, (t1 - t0).days, n, g, g - n * swap("EURGBP", t0.floor("D"), s) * (t1.floor("D") - t0.floor("D")).days / 365))
    return dict(combo=name, **summ(pd.DataFrame(out, columns="t side days notional gross net".split()), 8.4))

if __name__ == "__main__":
    h = Market("EURGBP").bars(60)[["open", "high", "low", "close"]]
    pick = [(k, v, h) for k, v in COMBOS.items() if k in ("plain", "fib", "turn", "trail", "tp", "fib+turn+trail+tp")]
    with ProcessPoolExecutor(3) as ex: d = pd.DataFrame(ex.map(job, pick))
    print(d.to_string()); len(sys.argv) > 1 and d.to_json(sys.argv[1], orient="records")
