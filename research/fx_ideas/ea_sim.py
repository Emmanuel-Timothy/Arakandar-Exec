"""Tick simulation of "EA Miracle88.mq4" (a martingale grid) on a small 1:100 account.
Research only: no orders, no risk-gate or order-path code.

Rules, read from the file with its default inputs (1 point = 0.00001 on 5-digit EURUSD, 0.01 on 2-digit gold):
 - Flat: at the start of a candle, buy if the last closed candle was up, sell if it was down. 0.01 lot.
 - Averaging: at the start of a candle, if price is >= 50 points against the NEWEST position, add another in the same
   direction. Lot = 0.01 x 1.3^n rounded to 0.01. At most 20 positions.
 - Exit: take profit at average price +100 points; once +80 points, a stop at average +50 points replaces it and then
   steps up 50 points at a time; or close all when floating profit > 5% of balance.
 - No stop loss: "Cutloss_Prosen = -100" only fires after a loss bigger than the whole balance.
Broker: margin = notional/100, order refused if free margin is short, stop-out at 50% margin level closes the biggest
loser first (MT4 behaviour). Swaps charged at 21:00 UTC (Wednesday x3).
Simplification: "start of candle" = first tick of the candle (the EA allows the first 9 ticks)."""
from __future__ import annotations
import glob, json, os, sys
import numpy as np, pandas as pd
from numba import njit

@njit(cache=True)
def run(t, b, a, half, bar_ms, i0, t_end, pt, contract, bal0, lot1, mult, step, tp, ts, tstep, tp_pct, max_op, swl, sws, lev, eqout, max_loss_pct):
    """half >= 0: replace the quoted spread with mid +- half. Returns result tuple; eqout gets day-end equity (NaN after)."""
    bal = bal0; n = 0; px = np.zeros(64); lt = np.zeros(64); side = 0; sl = 0.0; swp = 0.0
    peak = bal0; mdd = 0.0; maxn = 0; baskets = 0; wins = 0; nstop = 0; ruin_t = -1; traded = 0.0
    bar = -1; o = 0.0; c = 0.0; prev = 0; busy = -1; mn = contract * lot1 / lev; maxlot = 0.0; worst = 0.0
    day = -1; d0 = (t[i0] - 21 * 3600000) // 86400000; refused = 0; won = 0.0; lost = 0.0
    i = i0
    while i < len(t) and t[i] < t_end:
        if half >= 0:
            m = (a[i] + b[i]) / 2; bid = m - half; ask = m + half
        else:
            bid = b[i]; ask = a[i]
        dd = (t[i] - 21 * 3600000) // 86400000
        if dd != day:
            if day >= 0 and n > 0:
                L = lt[:n].sum(); wd = (day + 4) % 7       # epoch day 0 = Thursday (4); roll at end of trading day `day`
                # trading day `day` spans 21:00 day -> 21:00 day+1, i.e. calendar day day+1; triple on Wednesday
                k = 0.0 if wd in (5, 6) else (3.0 if (wd + 1) % 7 == 3 else 1.0)
                swp -= k * L * contract * bid * (swl if side > 0 else sws) / 365.0
            day = dd
        nb = t[i] // bar_ms; new = nb != bar
        if new:
            if bar >= 0: prev = 1 if c > o else (-1 if c < o else 0)
            bar = nb; o = bid
        c = bid
        if n > 0:
            L = lt[:n].sum(); avg = (px[:n] * lt[:n]).sum() / L
            close_px = bid if side > 0 else ask
            fl = side * (close_px - avg) * L * contract + swp
            eq = bal + fl; margin = L * contract * avg / lev
            if eq > peak: peak = eq
            if peak > 0 and 1 - eq / peak > mdd: mdd = 1 - eq / peak
            if fl < worst: worst = fl
            move = side * (close_px - avg); done = False
            # stop-out: close largest losing position, one at a time
            if eq < 0.5 * margin:
                nstop += 1
                while n > 0 and eq < 0.5 * margin:
                    j = 0; w = 1e18
                    for q in range(n):
                        pl = side * (close_px - px[q]) * lt[q]
                        if pl < w: w = pl; j = q
                    sh = swp * lt[j] / L; r = w * contract + sh; bal += r; swp -= sh; lost -= r
                    for q in range(j, n - 1): px[q] = px[q + 1]; lt[q] = lt[q + 1]
                    n -= 1
                    if n > 0:
                        L = lt[:n].sum(); avg = (px[:n] * lt[:n]).sum() / L
                        eq = bal + side * (close_px - avg) * L * contract + swp; margin = L * contract * avg / lev
                    sl = 0.0
                if n == 0: swp = 0.0
                if bal < 0: bal = 0.0
                if bal > 0: mdd = max(mdd, 1 - bal / peak)
                else: mdd = 1.0
            else:
                ex = 0.0
                if max_loss_pct > 0 and fl < -max_loss_pct * bal: done = True; ex = close_px
                elif sl > 0 and side * (close_px - sl) <= 0: done = True; ex = close_px     # stop fills at market
                elif sl == 0 and move >= tp * pt - 1e-9: done = True; ex = avg + side * tp * pt
                elif tp_pct > 0 and fl > tp_pct * bal: done = True; ex = close_px
                if done:
                    r = side * (ex - avg) * L * contract + swp; bal += r; baskets += 1
                    if r > 0: wins += 1; won += r
                    else: lost -= r
                    n = 0; sl = 0.0; swp = 0.0
                elif move > ts * pt:
                    if sl == 0: sl = avg + side * tstep * pt
                    elif side * (close_px - sl) > ts * pt: sl = sl + side * tstep * pt
            if n == 0 and bal < contract * lot1 * ask / lev * 1.0:
                ruin_t = t[i]; break
        if new and prev != 0 or (new and n > 0):
            lot = 0.0; s = side
            if n == 0: s = prev; lot = lot1
            elif n < max_op and side * ((ask if side > 0 else bid) - px[n - 1]) <= -step * pt + 1e-9:
                lot = np.floor(lot1 * mult ** n * 100 + 0.5) / 100
                if lot < 0.01: lot = 0.01
            if lot > 0:
                e = ask if s > 0 else bid; L = lt[:n].sum(); fl = 0.0; mg = 0.0
                if n > 0:
                    avg = (px[:n] * lt[:n]).sum() / L; fl = side * ((bid if side > 0 else ask) - avg) * L * contract + swp; mg = L * contract * avg / lev
                if bal + fl - mg >= lot * contract * e / lev:
                    side = s; px[n] = e; lt[n] = lot; n += 1; traded += lot
                    if n > maxn: maxn = n
                    if lot > maxlot: maxlot = lot
                else:
                    refused += 1
        k = dd - d0
        if 0 <= k < len(eqout):
            if n > 0:
                L = lt[:n].sum(); avg = (px[:n] * lt[:n]).sum() / L
                eqout[k] = bal + side * ((bid if side > 0 else ask) - avg) * L * contract + swp
            else: eqout[k] = bal
        i += 1
    if n > 0 and i > i0:
        j = i - 1; L = lt[:n].sum(); avg = (px[:n] * lt[:n]).sum() / L
        m = (a[j] + b[j]) / 2; h = half if half >= 0 else (a[j] - b[j]) / 2
        bal += side * (m - side * h - avg) * L * contract + swp
    return bal, ruin_t, mdd, baskets, wins, maxn, maxlot, nstop, refused, traded, worst, won, lost

DATA = os.environ.get("FX_TICKS", "/tmp/fxd/out")
OUT = os.environ.get("OUT", "/mnt/project-files/backtests/fx_ea_fib_reversal")
DAY = 86_400_000
# half-spread: 1.2 pips EURUSD, $0.30 gold (same retail costs as the earlier reports). Swaps %/yr of notional, + = you pay.
SYMS = {"EURUSD": dict(pt=1e-5, contract=100_000.0, half=0.00006, swl=0.025, sws=-0.005, scale=1.0, years=range(2010, 2023)),
        "XAUUSD": dict(pt=0.01, contract=100.0, half=0.15, swl=0.065, sws=0.015, scale=100.0, years=range(2011, 2019))}
BASE = dict(lot1=0.01, mult=1.3, step=50.0, tp=100.0, ts=80.0, tstep=50.0, tp_pct=0.05, max_op=20, max_loss_pct=0.0, bal=60.0)

def ticks(sym, years):
    """Ticks for the given years. The EURUSD-2014 branch also holds 2013, so every file is cut to its own year."""
    k = SYMS[sym]["scale"]; o = []
    for y in years:
        f = f"{DATA}/{sym}_{y}.npz"
        if not os.path.exists(f): print("missing", f); continue
        z = np.load(f); t = z["t"]; lo, hi = (int(pd.Timestamp(f"{v}-01-01").value // 10**6) for v in (y, y + 1)); i, j = np.searchsorted(t, [lo, hi])
        o.append((t[i:j], z["b"][i:j] * k, z["a"][i:j] * k)); del z
    return tuple(np.concatenate([x[q] for x in o]) for q in range(3))

def one(sym, T, i0, days, tf, half=None, cent=False, **kw):
    s, p = SYMS[sym], {**BASE, **kw}; t, b, a = T; eq = np.full(int(days) + 2, np.nan)
    r = run(t, b, a, s["half"] if half is None else half, tf * 60_000, i0, t[i0] + int(days * DAY), s["pt"], s["contract"] / (100 if cent else 1),
            p["bal"], p["lot1"], p["mult"], p["step"], p["tp"], p["ts"], p["tstep"], p["tp_pct"], p["max_op"], s["swl"], s["sws"], 100.0, eq, p["max_loss_pct"])
    return dict(zip("bal ruin_t mdd baskets wins maxn maxlot nstop refused traded worst won lost".split(), r)), eq

def study(sym, T, tf, every=14, **kw) -> pd.DataFrame:
    """A fresh account every `every` days, each run for up to a year. dead = days until it can't open 0.01 lot any more;
    dbl = days until day-end equity first doubled."""
    t = T[0]; rows = []; B = {**BASE, **kw}["bal"]
    for s in range(int(t[0]), int(t[-1]) - 366 * DAY, every * DAY):
        i0 = int(np.searchsorted(t, s))
        if t[i0] - s > 5 * DAY: continue
        r, eq = one(sym, T, i0, 365, tf, **kw); h = np.flatnonzero(eq >= 2 * B)
        r.update(start=str(pd.Timestamp(t[i0], unit="ms")), dead=(r["ruin_t"] - t[i0]) / DAY if r["ruin_t"] > 0 else np.inf,
                 dbl=float(h[0]) if len(h) else np.inf, ret=r["bal"] / B - 1, peak=np.nanmax(np.r_[B, eq]) / B - 1); rows.append(r)
    return pd.DataFrame(rows)

def summarise(d: pd.DataFrame) -> dict:
    q = lambda x: round(float(x), 3); f = d.dead[np.isfinite(d.dead)]
    return dict(n=len(d), ruin_week=q((d.dead <= 7).mean()), ruin_month=q((d.dead <= 30).mean()), ruin_year=q((d.dead <= 365).mean()), median_days_to_ruin=q(f.median()) if len(f) else None,
                p_double_before_ruin=q(np.isfinite(d.dbl).mean()), p_profit_year=q((d.ret > 0).mean()), median_ret=q(d.ret.median()), mean_ret=q(d.ret.mean()), best=q(d.ret.max()),
                median_peak=q(d.peak.median()), basket_win=q(d.wins.sum() / max(d.baskets.sum() + d.nstop.sum(), 1)), baskets=q(d.baskets.median()), maxn=q(d.maxn.median()), gain_loss=q(d.won.sum() / max(d.lost.sum(), 1e-9)))
