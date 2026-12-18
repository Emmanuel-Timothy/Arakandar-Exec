"""Cross-sectional and regime FX strategies on the 9 G10 currencies vs USD (research only).

  H10_CSV=... RATES_CSV=... python research/fx_xs/study.py [--out DIR]

Every strategy: signal at day-t close, rebalanced on its schedule, traded at the next day's close,
scaled to 8% target vol with gross leverage <= 1.5x, charged half-spreads, swaps (rate differential)
and a 1%/yr retail financing markup on every leg. Walk-forward: each year from 2014 the parameter
set with the best Sharpe on 2009..last year is used for the next year (expanding window).
"""
from __future__ import annotations
import argparse, itertools, json, os
import numpy as np, pandas as pd
from common import spot, rates, backtest, stats, vol_scale, CCY

PX = spot("1994-01-03")                  # long warm-up for 5y value
RT = rates(PX.loc["2008-01-01":].index)


def sched(idx: pd.DatetimeIndex, freq: str) -> pd.DatetimeIndex:
    s = pd.Series(idx, index=idx)
    key = idx.to_period("M") if freq == "M" else idx.to_period("W-FRI")
    return pd.DatetimeIndex(s.groupby(key).last().to_numpy())


def xs_book(score: pd.DataFrame, k: int = 3) -> pd.DataFrame:
    """Long the top k, short the bottom k (equal weight) by score."""
    r = score.rank(axis=1, ascending=False)
    n = score.notna().sum(1)
    w = (r <= k).astype(float) - (r > n.to_numpy()[:, None] - k).astype(float)
    return w.where(score.notna(), 0.0) / k


def rate_diff(px: pd.DataFrame) -> pd.DataFrame:
    rt = rates(px.index)
    return rt[CCY].sub(rt["USD"], axis=0)


LOGP = np.log(PX)
VOL = PX.pct_change().rolling(63).std()


def sig_mom(L: int, skip: int = 0, k: int = 3, freq: str = "M"):
    sc = (LOGP.shift(skip) - LOGP.shift(L)) / VOL
    return xs_book(sc.loc[sched(PX.index, freq)], k)


def sig_value(L: int, k: int = 3, freq: str = "M"):
    sc = -(LOGP - LOGP.rolling(L).mean())        # cheap vs its own L-day average = buy
    return xs_book(sc.loc[sched(PX.index, freq)], k)


def sig_rev(L: int, k: int = 3, freq: str = "W"):
    sc = -(LOGP - LOGP.shift(L)) / VOL
    return xs_book(sc.loc[sched(PX.index, freq)], k)


def sig_carry_mom(L: int, k: int = 3, freq: str = "M"):
    rd = rate_diff(PX.loc["2008-01-01":]).reindex(PX.index)
    z = lambda x: x.sub(x.mean(1), axis=0).div(x.std(1), axis=0)
    sc = z(rd) + z((LOGP - LOGP.shift(L)) / VOL)
    return xs_book(sc.loc[sched(PX.index, freq)], k)


def sig_composite(L: int, V: int, k: int = 3, freq: str = "M"):
    rd = rate_diff(PX.loc["2008-01-01":]).reindex(PX.index)
    z = lambda x: x.sub(x.mean(1), axis=0).div(x.std(1), axis=0)
    sc = z(rd) + z((LOGP - LOGP.shift(L)) / VOL) + z(-(LOGP - LOGP.rolling(V).mean()))
    return xs_book(sc.loc[sched(PX.index, freq)], k)


def sig_dollar(L: int, freq: str = "W"):
    """Time-series trend of the USD vs the equal-weight basket: all 9 long or all 9 short."""
    b = LOGP.mean(1)
    s = np.sign(b - b.shift(L))
    w = pd.DataFrame(np.repeat(s.to_numpy()[:, None], len(CCY), 1), PX.index, CCY) / len(CCY)
    return w.loc[sched(PX.index, freq)]


def sig_ts_er(L: int, er_min: float, freq: str = "W"):
    """Per-currency trend, only held while the Kaufman efficiency ratio over L days is >= er_min."""
    ch = LOGP - LOGP.shift(L)
    path = LOGP.diff().abs().rolling(L).sum()
    er = ch.abs() / path
    w = np.sign(ch).where(er >= er_min, 0.0) / len(CCY)
    return w.loc[sched(PX.index, freq)]


def sig_vol_regime(L: int, q: float, freq: str = "W"):
    """XS momentum, but flat when basket realised vol is above its trailing q-quantile (stress filter)."""
    base = sig_mom(L, freq=freq)
    bv = PX.pct_change().mean(1).rolling(21).std()
    thr = bv.rolling(756, min_periods=252).quantile(q)
    on = (bv <= thr).reindex(base.index).fillna(False)
    return base.mul(on.astype(float), axis=0)


FAMILIES = {
    "xs_momentum": (sig_mom, {"L": [21, 63, 126, 252], "freq": ["W", "M"]}),
    "xs_value": (sig_value, {"L": [756, 1260, 1764], "freq": ["M"]}),
    "xs_reversal": (sig_rev, {"L": [3, 5, 10, 21], "freq": ["W"]}),
    "carry_plus_mom": (sig_carry_mom, {"L": [63, 126, 252], "freq": ["M"]}),
    "composite_cmv": (sig_composite, {"L": [63, 252], "V": [756, 1260], "freq": ["M"]}),
    "dollar_trend": (sig_dollar, {"L": [21, 63, 126, 252], "freq": ["W"]}),
    "ts_trend_er": (sig_ts_er, {"L": [21, 63, 126], "er_min": [0.0, 0.2, 0.35], "freq": ["W"]}),
    "xs_mom_volfilter": (sig_vol_regime, {"L": [63, 126, 252], "q": [0.5, 0.8], "freq": ["W"]}),
}
START, OOS = "2009-01-01", 2014


def run(fn, p, rt=True, start=START, end=None):
    w = vol_scale(fn(**p).loc["2006-01-01":], PX)
    px = PX.loc[start:end]
    return backtest(w, px, RT.reindex(px.index) if rt else None)


def walk_forward(name: str, fn, grid: dict) -> tuple[pd.Series, list, dict]:
    combos = [dict(zip(grid, v)) for v in itertools.product(*grid.values())]
    res = {json.dumps(p): run(fn, p) for p in combos}
    full = {k: stats(v.net) for k, v in res.items()}
    oos, picks = [], []
    for y in range(OOS, 2027):
        best = max(res, key=lambda k: stats(res[k].net.loc[START:f"{y-1}-12-31"])["sharpe"])
        picks.append((y, best)); oos.append(res[best].net.loc[f"{y}-01-01":f"{y}-12-31"])
    return pd.concat(oos), picks, full, res


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--out", default="out/fx_xs"); a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    report, oos_all = {}, {}
    for name, (fn, grid) in FAMILIES.items():
        oos, picks, full, res = walk_forward(name, fn, grid)
        oos_all[name] = oos
        best_full = max(full, key=lambda k: full[k]["sharpe"])
        bf = res[best_full]
        # spot-only, pre-2009 check of the in-sample best params (no rate data before 2008)
        pre = run(fn, json.loads(best_full), rt=False, start="2000-01-01", end="2008-12-31").net
        report[name] = {"oos_2014_2026": stats(oos), "picks": picks, "best_full_params": best_full,
                        "best_full_2009_2026": full[best_full],
                        "best_full_parts_%yr": {c: round(bf[c].mean() * 261 * 100, 2) for c in ("spot", "carry", "fin", "cost")},
                        "avg_gross_lev": round(bf.gross_lev.mean(), 2),
                        "spot_only_2000_2008": stats(pre), "all_params": full}
        print(name, "OOS", report[name]["oos_2014_2026"], "| full best", best_full, full[best_full], flush=True)
    eq = pd.DataFrame(oos_all)
    blend = eq.mean(1)
    report["equal_blend_oos"] = stats(blend)
    report["oos_corr"] = eq.corr().round(2).to_dict()
    eq.to_csv(f"{a.out}/oos_returns.csv")
    json.dump(report, open(f"{a.out}/report.json", "w"), indent=1, default=str)
    print("blend", report["equal_blend_oos"])


if __name__ == "__main__":
    main()
