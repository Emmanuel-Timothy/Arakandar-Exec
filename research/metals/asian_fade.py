"""Quiet-hours mean reversion ("Asian range fade", the classic night-scalper idea) on FX and gold,
with the real bid/ask spreads from the tick data (research only, needs pandas+numba).

  METALS_DATA=... python research/metals/asian_fade.py EURUSD GBPUSD AUDUSD USDJPY XAUUSD

Rule (15-minute mid bars): between 23:00 and 05:45 UTC, when a bar closes more than k standard
deviations away from its 20-bar mean, fade it at the next bar's open: target = the mean at entry,
stop = entry -/+ 1.5 x the distance to the target, everything closed at 06:00 UTC. Fills: entry and
target/time exits pay half the bar's measured spread, stops one full spread more. No swap (flat by
06:00, the position never crosses the 21:00 roll). Settings are picked on 2011-2014 and judged on
2015-2018; each trade is reported in basis points of notional.
"""
from __future__ import annotations
import glob, sys
import numpy as np, pandas as pd, numba as nb
import common as c


def bars15(sym: str) -> pd.DataFrame:
    p = f"{c.D}{sym}_15m.parquet"
    try:
        return pd.read_parquet(p)
    except FileNotFoundError:
        pass
    m = pd.concat(pd.read_parquet(f) for f in sorted(glob.glob(f"{c.D}{sym}_20??_1m.parquet"))).sort_index()
    m = m[~m.index.duplicated()]
    k = c.SCALE.get(sym, 1.0)
    b = m.resample("15min").agg(dict(open="first", high="max", low="min", close="last", spread="max")).dropna()
    for col in ("open", "high", "low", "close", "spread"):
        b[col] *= k
    b.to_parquet(p)
    return b


@nb.njit(cache=True)
def _run(o, h, l, cl, mean, sd, spr, win, last, k, stop_mult):
    n = len(o); out = np.empty((n, 6)); m = 0
    pos = 0; ep = 0.0; tp = 0.0; sp = 0.0; ei = 0; sig = 0; sig_tp = 0.0
    for i in range(1, n):
        if pos == 0 and sig != 0 and win[i]:
            pos = sig; ep = o[i]; tp = sig_tp; ei = i
            sp = ep - stop_mult * (tp - ep)          # tp-ep has the sign of pos
            if (pos == 1 and tp <= ep) or (pos == -1 and tp >= ep):
                pos = 0
        sig = 0
        if pos != 0:
            xp = np.nan; xt = 0.0
            if pos == 1:
                if l[i] <= sp: xp = min(o[i], sp); xt = 1.0
                elif h[i] >= tp: xp = max(o[i], tp); xt = 2.0
            else:
                if h[i] >= sp: xp = max(o[i], sp); xt = 1.0
                elif l[i] <= tp: xp = min(o[i], tp); xt = 2.0
            if np.isnan(xp) and (last[i] or not win[i]):
                xp = cl[i]
            if not np.isnan(xp):
                out[m, 0] = ei; out[m, 1] = i; out[m, 2] = pos; out[m, 3] = ep; out[m, 4] = xp; out[m, 5] = xt
                m += 1; pos = 0
                continue
        if pos == 0 and win[i] and not last[i] and sd[i] > 0:
            z = (cl[i] - mean[i]) / sd[i]
            if z > k: sig = -1; sig_tp = mean[i]
            elif z < -k: sig = 1; sig_tp = mean[i]
    return out[:m]


def trades(sym: str, k: float, stop_mult: float = 1.5, n: int = 20) -> pd.DataFrame:
    b = bars15(sym)
    hr = b.index.hour + b.index.minute / 60
    win = ((hr >= 23) | (hr < 6)) & (b.index.dayofweek != 5) & ~((b.index.dayofweek == 4) & (hr >= 21))
    last = (b.index.hour == 5) & (b.index.minute == 45)
    mean = b.close.rolling(n).mean(); sd = b.close.rolling(n).std()
    raw = _run(*(x.to_numpy(float) for x in (b.open, b.high, b.low, b.close, mean, sd)),
               (b.spread / b.close).to_numpy(float), np.asarray(win), np.asarray(last), k, stop_mult)
    t = pd.DataFrame(raw, columns=["ei", "xi", "d", "ep", "xp", "xt"])
    ei, xi = t.ei.astype(int).to_numpy(), t.xi.astype(int).to_numpy()
    spr = (b.spread / b.close).to_numpy()
    t["t_in"] = b.index[ei]
    t["gross"] = t.d * (t.xp / t.ep - 1)
    t["cost"] = spr[ei] / 2 + spr[xi] / 2 * (1 + (t.xt == 1))
    t["net"] = t.gross - t.cost
    return t


if __name__ == "__main__":
    rows = []
    for sym in sys.argv[1:] or ["EURUSD"]:
        for k in (1.5, 2.0, 2.5, 3.0):
            for sm in (1.0, 1.5, 3.0):
                t = trades(sym, k, sm)
                for per, a, b_ in (("pick 2011-14", "2011", "2014"), ("test 2015-18", "2015", "2018")):
                    tt = t[(t.t_in >= a) & (t.t_in < str(int(b_) + 1))]
                    yrs = max(1e-9, tt.t_in.dt.year.nunique())
                    rows.append(dict(sym=sym, k=k, stop=sm, period=per, trades_per_yr=round(len(tt) / yrs),
                                     win=round((tt.net > 0).mean(), 2), gross_bp=round(tt.gross.mean() * 1e4, 2),
                                     cost_bp=round(tt.cost.mean() * 1e4, 2), net_bp=round(tt.net.mean() * 1e4, 2),
                                     net_pct_yr_at_1x=round(tt.net.sum() / yrs * 100, 1)))
    print(pd.DataFrame(rows).to_string())
