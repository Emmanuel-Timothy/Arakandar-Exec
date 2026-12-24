"""Every on/off combination of RangeCombo through the REAL backtest engine (executor + risk gate + SimBroker) on Fed H.10 daily
rates. python research/fx_ideas/combo_report.py [out.json]   Research only.

EURGBP periods: 1999-2008 was never used in the earlier study; 2009-2017 is where the base settings were picked; 2018-2026 was the
earlier test period. The switch settings are fixed in advance (the class defaults), not tuned. The other pairs give more trades to
judge each switch. Swaps (policy-rate difference + 1%/yr markup) are charged after the run, because the engine has none."""
from __future__ import annotations

import functools, itertools, json, os, sys
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, date, datetime
from decimal import Decimal as D
from pathlib import Path

import numpy as np, pandas as pd

HERE = Path(__file__).resolve().parent; sys.path[:0] = [str(HERE.parents[1]), str(HERE)]
from engine import common  # noqa: E402
from fluyt.backtest.engine import run_backtest_sync  # noqa: E402
from fluyt.backtest.fred import pair_series, parse_rates  # noqa: E402
from fluyt.config import AppConfig  # noqa: E402
from fluyt.strategies import RangeCombo  # noqa: E402
from fluyt.strategy.base import Bar  # noqa: E402

H10 = os.environ.get("H10_CSV", "/mnt/project-files/data/fred/h10_daily.csv")
FULL = {"EURGBP": 1.7, "AUDNZD": 2.0, "EURUSD": 1.1, "GBPUSD": 1.2, "AUDUSD": 2.0, "NZDUSD": 2.5, "USDJPY": 1.3, "EURJPY": 1.6}  # spread, bp
PER = {"1999-2008": ("1999-01-01", "2009-01-01"), "2009-2017": ("2009-01-01", "2018-01-01"), "2018-2026": ("2018-01-01", "2027-01-01")}
SW = {"fib": dict(fib=True), "turn": dict(reversal=True), "trail": dict(trailing=True), "tp": dict(take_profit_pct=0.0025)}
COMBOS = {"+".join(c) or "plain": {k: v for x in c for k, v in SW[x].items()} for n in range(5) for c in itertools.combinations(SW, n)}
# policy rates before the rates file starts (yearly averages, approximate, from memory): only used for 1999-2008 EURGBP swaps
OLD = {"GBP": [5.3, 6.0, 5.1, 4.0, 3.7, 4.4, 4.65, 4.6, 5.5], "EUR": [2.7, 4.0, 4.3, 3.2, 2.3, 2.0, 2.0, 2.8, 3.85]}
CAP, RISK = 10_000, 0.005

def app(sym: str, slip: float) -> AppConfig:
    big = {c: 10**9 for c in ("stock", "fx", "crypto", "commodity")}
    return AppConfig.model_validate({"risk": {"max_position_notional_per_asset": big, "max_position_notional_per_class": big, "max_total_exposure": 10**9,
        "max_order_notional": 10**9, "max_daily_loss": 10**8, "symbols": {sym: {"asset_class": "fx"}}},
        "instruments": {sym: {"venue": "oanda", "venue_symbol": sym[:3] + "_" + sym[3:], "base_asset": sym[:3], "quote_ccy": "USD", "hours": "fx"}},
        "backtest": {"fee_bps": 0, "slippage_bps": slip, "max_volume_participation": None, "initial_cash": CAP, "allow_short": True, "enforce_cash": False, "max_fill_wait_s": 864000}})

def swap(sym: str, d: pd.Timestamp, side: int) -> float:
    if d.year < 2008: diff = (OLD["GBP"][d.year - 1999] - OLD["EUR"][d.year - 1999]) / 100
    else: common.MARKUP.setdefault(sym, 1.0); diff = float(common.swap_rates(sym, pd.DatetimeIndex([d]))[0].iloc[0]) - .01
    if diff != diff: diff = .02  # early 2008: rates file starts mid-January
    return side * diff + .01

def trades(sym: str, bars: list[Bar], kw: dict, slip: float) -> pd.DataFrame:
    r = run_backtest_sync(app(sym, slip), functools.partial(RangeCombo, symbol=sym, capital=CAP, risk_per_trade=RISK, lot="0.01", **kw), {sym: bars})
    assert r.halted is None and not r.metrics.rejected, (r.halted, r.metrics)
    f = r.fills; out = []
    for a, b in zip(f[::2], f[1::2]):
        s = a.side.sign; assert b.side.sign == -s and a.qty == b.qty
        t0, t1 = (pd.Timestamp(x.ts, unit="s").floor("D") for x in (a, b)); g = float(s * (b.price - a.price) * a.qty)
        out.append((t0, s, (t1 - t0).days, float(a.price * a.qty), g, g - float(a.price * a.qty) * swap(sym, t0, s) * (t1 - t0).days / 365))
    return pd.DataFrame(out, columns="t side days notional gross net".split())

def summ(t: pd.DataFrame, yrs: float) -> dict:
    if not len(t): return dict(n=0)
    r = t.net / (CAP * RISK); eq = CAP + np.r_[0, t.net.cumsum()]; q = lambda x, d=3: round(float(x), d)
    return dict(n=len(t), per_yr=q(len(t) / yrs, 1), win=q((t.net > 0).mean()), R=q(r.mean()), t=q(r.mean() / r.std() * len(r) ** .5, 2) if len(t) > 2 else None, pct_yr=q(t.net.sum() / CAP / yrs * 100, 2),
                dd=q((1 - eq / np.maximum.accumulate(eq)).max() * 100, 1), days=q(t.days.mean(), 0), lev=q((t.notional / CAP).max(), 2))

def job(a: tuple) -> list[dict]:
    sym, name, kw = a; s = pair_series(parse_rates(Path(H10).read_text()), sym); start = date(1999, 1, 4) if sym in ("EURGBP",) else date(2007, 12, 1)
    bars = []
    for d, p in s.items():
        if d >= start: t = datetime(d.year, d.month, d.day, tzinfo=UTC).timestamp(); bars.append(Bar(sym, t, t + 86400, p, p, p, p))
    t = trades(sym, bars, kw, FULL[sym] / 2); out = []
    for p, (lo, hi) in PER.items():
        if sym != "EURGBP" and p == "1999-2008": continue
        x = t[(t.t >= lo) & (t.t < hi)]; yrs = 8.93 if p == "2018-2026" else 9.0 if p == "2009-2017" else 9.8
        out.append(dict(sym=sym, combo=name, per=p, **summ(x, yrs), nets=[round(v / (CAP * RISK), 4) for v in x.net]))
    return out

if __name__ == "__main__":
    jobs = [(s, n, k) for s in FULL for n, k in COMBOS.items()] + [("EURGBP", f"plain {n}", k) for n, k in {"window 40": dict(window=40), "window 60": dict(window=60), "window 80": dict(window=80), "entry 1.75": dict(entry_z=1.75), "entry 2.25": dict(entry_z=2.25), "stop 2": dict(stop_sd=2.0), "stop 4": dict(stop_sd=4.0)}.items()]
    with ProcessPoolExecutor(4) as ex: rows = [r for x in ex.map(job, jobs) for r in x]
    if len(sys.argv) > 1: Path(sys.argv[1]).write_text(json.dumps(rows))
    d = pd.DataFrame(rows); e = d[d.sym == "EURGBP"]
    print(e.drop(columns=["nets", "sym"]).set_index(["combo", "per"]).unstack()[["n", "R", "t", "pct_yr", "dd"]].reindex([*COMBOS, *[c for c in e.combo.unique() if c not in COMBOS]]).to_string())
    print("\nall 8 pairs pooled, every period"); g = []
    for c in COMBOS:
        v = np.concatenate([np.array(x, float) for x in d[(d.combo == c)].nets]); w = np.concatenate([np.array(x, float) for x in d[(d.combo == c) & (d.sym != "EURGBP")].nets])
        g.append(dict(combo=c, n=len(v), R=round(v.mean(), 3), t=round(v.mean() / v.std() * len(v) ** .5, 2), other7_R=round(w.mean(), 3), other7_t=round(w.mean() / w.std() * len(w) ** .5, 2)))
    print(pd.DataFrame(g).to_string())
