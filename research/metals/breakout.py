"""Hourly channel breakout on gold, silver and FX (research only, needs pandas+numba).

  METALS_DATA=... python research/metals/breakout.py

The rule is the one that survived the crypto study (research/intraday, PR #19), carried over
UNCHANGED so the metals/FX result is a true out-of-sample test: enter on an hourly close beyond
the prior N-hour high/low (N=96), only with the 200-hour EMA, stop 3 ATR(14) from the entry
signal close (checked intrabar, pessimistic), exit after 384 hours at the latest. A small grid
around it (N 48/96/192, stop 2/3/4 ATR) is reported only to show how fragile it is.

Costs: half the bar's measured bid/ask spread on entry and exit; stop exits pay one more full
half-spread of slippage; swap at each 21:00 UTC roll held through (Wednesday x3) at the policy-rate
differential plus the broker markup (common.MARKUP). Sizing: 0.25% of equity at risk per trade,
at most 1x equity per trade and 1.5x in total (the bot's effective-leverage cap).
"""
from __future__ import annotations
import numpy as np, pandas as pd, numba as nb
import common as c


def weekday_only(h: pd.DataFrame) -> pd.DataFrame:
    i = h.index; dow = i.dayofweek; hr = i.hour
    return h[~((dow == 5) | ((dow == 4) & (hr >= 21)) | ((dow == 6) & (hr < 22)))]


@nb.njit(cache=True)
def _run(o, h, l, cl, a, up, dn, ema, n_stop, max_bars):
    n = len(o); out = np.empty((n, 6)); m = 0
    pos = 0; ep = 0.0; sp = 0.0; ei = 0; sig = 0
    for i in range(1, n):
        if pos == 0 and sig != 0:
            pos = sig; ep = o[i]; ei = i
            sp = cl[i - 1] - n_stop * a[i - 1] if pos == 1 else cl[i - 1] + n_stop * a[i - 1]
            if (pos == 1 and sp >= ep) or (pos == -1 and sp <= ep):
                pos = 0
        sig = 0
        if pos != 0:
            xp = np.nan; xt = 0.0
            if pos == 1 and l[i] <= sp: xp = min(o[i], sp); xt = 1.0
            elif pos == -1 and h[i] >= sp: xp = max(o[i], sp); xt = 1.0
            elif i - ei + 1 >= max_bars: xp = cl[i]
            if not np.isnan(xp):
                out[m, 0] = ei; out[m, 1] = i; out[m, 2] = pos; out[m, 3] = ep; out[m, 4] = xp; out[m, 5] = xt
                m += 1; pos = 0
                continue
        if pos == 0 and not np.isnan(up[i]) and a[i] > 0:
            if cl[i] > up[i] and cl[i] > ema[i]: sig = 1
            elif cl[i] < dn[i] and cl[i] < ema[i]: sig = -1
    return out[:m]


def trades(sym: str, h: pd.DataFrame, n: int = 96, n_stop: float = 3.0, max_bars: int = 384, swap_sym: str | None = None) -> pd.DataFrame:
    pc = h.close.shift()
    tr = np.maximum(h.high - h.low, np.maximum((h.high - pc).abs(), (h.low - pc).abs()))
    atr = tr.ewm(alpha=1 / 14, adjust=False).mean()
    up = h.high.rolling(n).max().shift(); dn = h.low.rolling(n).min().shift()
    ema = h.close.ewm(span=200, adjust=False).mean()
    raw = _run(*(x.to_numpy(float) for x in (h.open, h.high, h.low, h.close, atr, up, dn, ema)), n_stop, max_bars)
    t = pd.DataFrame(raw, columns=["ei", "xi", "d", "ep", "xp", "xt"])
    if t.empty:
        return t
    ei, xi = t.ei.astype(int).to_numpy(), t.xi.astype(int).to_numpy()
    spr = (h.spread / h.close).to_numpy()
    t["t_in"] = h.index[ei]; t["t_out"] = h.index[xi] + pd.Timedelta(hours=1)
    t["gross"] = t.d * (t.xp / t.ep - 1)
    t["spread_cost"] = spr[ei] / 2 + spr[xi] / 2 * (1 + t.xt)
    # swap: number of 21:00 UTC rolls crossed, Wednesday roll counts 3 days
    lng, sht = c.swap_rates(swap_sym or sym, pd.DatetimeIndex(t.t_in.dt.normalize()))
    rolls = []
    for a_, b_ in zip(t.t_in, t.t_out):
        r = pd.date_range(a_.normalize() + pd.Timedelta(hours=21), b_, freq="D")
        r = r[(r > a_) & (r <= b_) & (r.dayofweek < 5)]
        rolls.append(len(r) + 2 * int((r.dayofweek == 2).sum()))
    yr = np.where(t.d > 0, lng.to_numpy(), sht.to_numpy())
    t["swap_cost"] = yr * np.array(rolls) / 360
    t["net"] = t.gross - t.spread_cost - t.swap_cost
    t["sd"] = (abs(t.ep - np.where(t.d > 0, h.close.to_numpy()[ei - 1] - n_stop * atr.to_numpy()[ei - 1],
                                   h.close.to_numpy()[ei - 1] + n_stop * atr.to_numpy()[ei - 1])) / t.ep).clip(lower=1e-4)
    t["sym"] = sym
    return t


def equity(t: pd.DataFrame, closes: dict[str, pd.Series], risk: float = 0.0025, cap_trade: float = 1.0,
           cap_total: float = 1.5, start: str | None = None, end: str | None = None) -> pd.Series:
    """Daily marked-to-market equity (fixed-fraction sizing on equity at entry; costs booked at exit)."""
    t = t.sort_values("t_in")
    if start: t = t[t.t_in >= start]
    if end: t = t[t.t_in < end]
    E = 1.0; open_ = {}; used = 0.0; pnl_days: dict = {}
    order = list(zip(t.t_in, t.t_out, t.index))
    outs = sorted((o_, k) for _, o_, k in order)
    oi = 0
    for tin, tout, k in order:
        while oi < len(outs) and outs[oi][0] <= tin:
            kk = outs[oi][1]; oi += 1
            if kk in open_:
                nt = open_.pop(kk); used -= nt; E += nt * t.at[kk, "net"]
        r = t.loc[k]
        nt = min(risk * E / r.sd, cap_trade * E, max(0.0, cap_total * E - used))
        if nt <= 0:
            continue
        open_[k] = nt; used += nt
        px = closes[r.sym]; seg = px[(px.index >= tin) & (px.index < tout - pd.Timedelta(hours=1))]
        path = np.r_[r.ep, seg.to_numpy()[1:], r.xp]
        times = list(seg.index[1:]) + [tout]
        moves = r.d * np.diff(path) / r.ep * nt
        for d_, v in zip(pd.DatetimeIndex(times).normalize(), moves):
            pnl_days[d_] = pnl_days.get(d_, 0.0) + v
        d_ = tout.normalize(); pnl_days[d_] = pnl_days.get(d_, 0.0) - nt * (r.spread_cost + r.swap_cost)
    while oi < len(outs):
        kk = outs[oi][1]; oi += 1
        if kk in open_:
            nt = open_.pop(kk); E += nt * t.at[kk, "net"]
    s = pd.Series(pnl_days).sort_index()
    idx = pd.date_range(t.t_in.min().normalize(), t.t_out.max().normalize(), freq="D")
    return 1.0 + s.reindex(idx).fillna(0).cumsum()   # additive on starting capital (no compounding of MTM)


if __name__ == "__main__":
    import sys
    syms = sys.argv[1:] or ["XAUUSD", "XAGUSD"]
    rows = []
    for sym in syms:
        h = weekday_only(c.hourly(sym))
        swap_sym = "XAUUSD" if sym == "PAXGUSDT" else sym
        for n in (48, 96, 192):
            for ns in (2.0, 3.0, 4.0):
                t = trades(sym, h, n, ns, 384, swap_sym)
                tt = t
                rows.append(dict(sym=sym, n=n, stop=ns, trades=len(tt), win=round((tt.net > 0).mean(), 2),
                                     gross_bp=round(tt.gross.mean() * 1e4, 1), spread_bp=round(tt.spread_cost.mean() * 1e4, 1),
                                     swap_bp=round(tt.swap_cost.mean() * 1e4, 1), net_bp=round(tt.net.mean() * 1e4, 1),
                                 hold_d=round(((tt.t_out - tt.t_in).dt.total_seconds() / 86400).mean(), 1)))
    print(pd.DataFrame(rows).to_string())
