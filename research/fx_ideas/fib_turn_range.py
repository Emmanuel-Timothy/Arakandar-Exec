"""Fibonacci retracement, turning-point and range entries on 1-minute FX/gold data, 2010-2018 (EURUSD to 2022).
python fib_turn_range.py SYM -> $WORK/SYM.json. Parameters are picked on data before 2015 and judged from 2015 on."""
from __future__ import annotations
import itertools, json, os, sys
import numpy as np, pandas as pd
from engine import Market, summ, zigzag
SPLIT = pd.Timestamp("2015-01-01"); WORK = os.environ.get("WORK", "/tmp/fxd/work"); FIB = [0.382, 0.5, 0.618]
LEVELS = sorted(set(np.round(np.arange(.30, .801, .04), 3)) | set(FIB))

def split(t): return dict(ins=summ(t[t.t < SPLIT]), oos=summ(t[t.t >= SPLIT]))

def control(M, b, tf, t, side, sd, td, hold, reps=5, seed=0):
    """Random bars and directions with the same stop/target sizes (in ATR) and holding limit as the real signals."""
    rng = np.random.default_rng(seed); n = len(sd) * reps; i = np.sort(rng.integers(50, len(b) - 2, n)); j = rng.integers(0, len(sd), n)
    s = rng.choice([-1, 1], n); c, a = b.close.to_numpy()[i], b.atr.to_numpy()[i]
    return split(M.trade(b.end.to_numpy()[i], s, c - s * sd[j] * a, c + s * td[j] * a, hold, overlap=True))

def legs(b, k, size):
    """Completed swing legs P->Q known at bar i (when Q is confirmed by a k x ATR turn), at least `size` ATR long."""
    D, A, B, C, _ = zigzag(*(b[c].to_numpy() for c in ("high", "low", "close", "atr")), k)
    i = np.flatnonzero(C)[1:]; q = A[i]; p = np.r_[np.nan, q[:-1]]; d = np.where(C[i] < 0, 1, -1)   # Q high -> up leg -> buy the dip
    ok = np.isfinite(p) & (d * (q - p) >= size * b.atr.to_numpy()[i]); return i[ok], d[ok], p[ok], q[ok]

def fib(M):
    rows, bounce = [], []
    for tf, (k, size) in itertools.product((15, 60, 240), ((2.0, 6.0), (3.0, 9.0))):
        b = M.bars(tf); i, d, p, q = legs(b, k, size); leg = np.abs(q - p); atr = b.atr.to_numpy()[i]; st = b.end.to_numpy()[i]; c = b.close.to_numpy()[i]
        end = np.r_[b.end.to_numpy(), np.full(400, len(M.o))]
        for f in LEVELS:
            L = q - d * f * leg; live = d * (c - L) > 0.05 * atr                   # level not already passed when the leg is confirmed
            sp, M.spread = M.spread, 0.0
            t = M.trade(st[live], d[live], (L - d * atr)[live], (L + d * atr)[live], 100 * tf, limit=L[live], expire=end[i + 100][live], cancel=q[live], overlap=True); M.spread = sp
            t = t[t.why < 3]; bounce.append(dict(tf=tf, k=k, level=f, n=len(t), up=int((t.why == 2).sum())))
            if f not in FIB: continue
            for sn, tn in itertools.product(("A", "tight"), ("B", "ext")):
                S = p - d * 0.1 * atr if sn == "A" else L - d * 0.15 * leg; T = q if tn == "B" else q + d * 0.272 * leg
                t = M.trade(st[live], d[live], S[live], T[live], 200 * tf, limit=L[live], expire=end[i + 100][live], cancel=q[live])
                r = dict(tf=tf, k=k, level=f, stop=sn, target=tn, **split(t))
                if len(t) >= 30:
                    z = t.q.to_numpy(); a = atr[live][z]; tgt = np.abs(T[live][z] - t.px.to_numpy()) / a
                    r["rand"] = control(M, b, tf, t, None, t.risk.to_numpy() / a, tgt, 200 * tf)
                rows.append(r)
    return rows, bounce

def turn_signals(b):
    """name -> (bar idx, side, stop level). All known at the bar's close."""
    o, h, l, c, a = (b[x].to_numpy() for x in ("open", "high", "low", "close", "atr")); out = {}
    for k in (1.0, 2.0, 3.0, 5.0):
        D, A, B, C, _ = zigzag(h, l, c, a, k); i = np.flatnonzero(C)[1:]; out[f"swing confirmed by {k:g} ATR"] = (i, C[i], A[i])
    g = b.close.diff(); r = (100 - 100 / (1 + g.clip(lower=0).ewm(alpha=1 / 14).mean() / (-g.clip(upper=0)).ewm(alpha=1 / 14).mean())).to_numpy(); r1 = np.r_[50, r[:-1]]
    lo5, hi5 = b.low.rolling(10).min().to_numpy(), b.high.rolling(10).max().to_numpy()
    for v in (30, 20):
        s = np.where((r1 < v) & (r >= v), 1, np.where((r1 > 100 - v) & (r <= 100 - v), -1, 0)); i = np.flatnonzero(s); out[f"RSI back through {v}/{100-v}"] = (i, s[i], np.where(s[i] > 0, lo5[i], hi5[i]))
    for n in (20, 50):
        pl, ph = b.low.rolling(n).min().shift(1).to_numpy(), b.high.rolling(n).max().shift(1).to_numpy()
        s = np.where((l < pl) & (c > pl), 1, np.where((h > ph) & (c < ph), -1, 0)); i = np.flatnonzero(s); out[f"false break of {n}-bar extreme"] = (i, s[i], np.where(s[i] > 0, l[i], h[i]))
        body = np.abs(c - o); rng = np.maximum(h - l, 1e-12)
        near = np.where(l <= b.low.rolling(n).min().to_numpy(), 1, np.where(h >= b.high.rolling(n).max().to_numpy(), -1, 0))
        pin = np.where((near > 0) & (np.minimum(o, c) - l > .6 * rng) & (c >= l + .6 * rng), 1, np.where((near < 0) & (h - np.maximum(o, c) > .6 * rng) & (c <= h - .6 * rng), -1, 0))
        i = np.flatnonzero(pin); out[f"pin bar at {n}-bar extreme"] = (i, pin[i], np.where(pin[i] > 0, l[i], h[i]))
        # double top/bottom: back within 0.25 ATR of an extreme made 10+ bars ago, then a close in the other direction
        ol, oh = b.low.shift(10).rolling(n).min().to_numpy(), b.high.shift(10).rolling(n).max().to_numpy()
        rl, rh = b.low.rolling(3).min().to_numpy(), b.high.rolling(3).max().to_numpy(); c1 = np.r_[np.nan, c[:-1]]
        s = np.where((np.abs(rl - ol) < .25 * a) & (c > o) & (c1 <= np.r_[np.nan, o[:-1]]), 1, np.where((np.abs(rh - oh) < .25 * a) & (c < o) & (c1 >= np.r_[np.nan, o[:-1]]), -1, 0)); i = np.flatnonzero(s)
        out[f"double top/bottom, {n} bars"] = (i, s[i], np.where(s[i] > 0, rl[i], rh[i]))
    return out

def turns(M):
    rows = []
    for tf in (15, 60, 240):
        b = M.bars(tf); c, a, e = b.close.to_numpy(), b.atr.to_numpy(), b.end.to_numpy()
        for name, (i, s, x) in turn_signals(b).items():
            k = i > 60; i, s, x = i[k], s[k], x[k]; stop = x - s * .1 * a[i]; d = np.maximum(s * (c[i] - stop), np.maximum(.5 * a[i], 3 * M.spread)); stop = c[i] - s * d
            for R in (1.0, 2.0, 3.0):
                t = M.trade(e[i], s, stop, c[i] + s * R * d, 100 * tf); r = dict(tf=tf, sig=name, R=R, **split(t))
                r["rand"] = control(M, b, tf, t, None, d / a[i], R * d / a[i], 100 * tf, reps=max(1, min(5, 60000 // max(len(d), 1)))); rows.append(r)
    return rows

def hindsight(M):
    """How much of each swing is left once the turn is confirmed (k x ATR)."""
    out = []
    for tf, k in itertools.product((60, 240), (2.0, 3.0, 5.0)):
        b = M.bars(tf); D, A, B, C, _ = zigzag(*(b[x].to_numpy() for x in ("high", "low", "close", "atr")), k); i = np.flatnonzero(C)[1:]; c = b.close.to_numpy()[i]; s = C[i][:-1]; at = b.atr.to_numpy()[i][:-1]
        full = np.abs(np.diff(A[i])) / at; real = s * np.diff(c) / at
        out.append(dict(tf=tf, k=k, n=len(full), full_swing_atr=round(full.mean(), 2), confirmed_to_confirmed_atr=round(real.mean(), 3), t=round(real.mean() / real.std() * np.sqrt(len(real)), 2), spread_atr=round(float((M.spread / at).mean()), 3)))
    return out

def rng_(M):
    """Range trading: fade a move of `z` std from the N-bar mean, target the mean, real stop at `sz` std."""
    rows = []
    for tf, N, z, sz in itertools.product((60, 240, 1440), (20, 50, 100, 200), (1.5, 2.0, 2.5), (1.5, 3.0)):
        b = M.bars(tf); c = b.close; m, sd = c.rolling(N).mean(), c.rolling(N).std(); q = ((c - m) / sd).to_numpy(); q1 = np.r_[0, q[:-1]]
        s = np.where((q < -z) & (q1 >= -z), 1, np.where((q > z) & (q1 <= z), -1, 0)); i = np.flatnonzero(s); s = s[i]; C, S, mm = c.to_numpy()[i], sd.to_numpy()[i], m.to_numpy()[i]
        t = M.trade(b.end.to_numpy()[i], s, C - s * sz * S, mm, N * tf); r = dict(tf=tf, N=N, z=z, sz=sz, **split(t))
        if len(t) >= 30: a = b.atr.to_numpy()[i]; r["rand"] = control(M, b, tf, t, None, sz * S / a, np.abs(mm - C) / a, N * tf)
        rows.append(r)
    return rows

if __name__ == "__main__":
    M = Market(sys.argv[1]); os.makedirs(WORK, exist_ok=True); fr, bo = fib(M)
    json.dump(dict(sym=M.sym, start=str(M.m.index[0]), end=str(M.m.index[-1]), minutes=len(M.m), fib=fr, bounce=bo, turns=turns(M), hindsight=hindsight(M), range=rng_(M)), open(f"{WORK}/{M.sym}.json", "w"), default=float)
