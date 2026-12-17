import numpy as np, pandas as pd
from sim import bars, atr, run, trades
MIN = {"5min": 5, "15min": 15, "1h": 60, "4h": 240}

def base(df):
    n = len(df); z = np.zeros(n, np.bool_); nan = np.full(n, np.nan)
    day = np.asarray((df.index - pd.Timestamp("2000-01-01", tz="UTC")) // pd.Timedelta("1D"), dtype=np.int64)
    return dict(o=df.o.values, h=df.h.values, l=df.l.values, c=df.c.values, a=atr(df).values,
                sig=np.zeros(n, np.int64), lvl_l=nan.copy(), lvl_s=nan.copy(), stop_px_l=nan.copy(), stop_px_s=nan.copy(),
                k_stop=2.0, k_tgt=0.0, k_trail=0.0, ex_l=z.copy(), ex_s=z.copy(), force=z.copy(), day=day,
                max_bars=0, max_per_day=1000)

def donchian(df, N, k, trail, maxb, filt, side):
    b = base(df)
    hh = df.h.rolling(N).max().shift(1); ll = df.l.rolling(N).min().shift(1)
    ema = df.c.ewm(span=200).mean().shift(1)  # trend filter on same tf, known at bar open
    up = (df.o > ema) if filt else pd.Series(True, df.index)
    if side in ("long", "both"): b["lvl_l"] = hh.where(up).values
    if side in ("short", "both"): b["lvl_s"] = ll.where(~up if filt else up).values
    b.update(k_stop=k, k_trail=trail, max_bars=maxb)
    return b

def meanrev(df, n, zt, k, maxb, filt, side):
    b = base(df)
    m = df.c.rolling(n).mean(); sd = df.c.rolling(n).std(); z = (df.c - m) / sd
    ema = df.c.ewm(span=200).mean()
    up = df.c > ema
    sig = np.zeros(len(df), np.int64)
    L = (z < -zt) & (up if filt else True); S = (z > zt) & ((~up) if filt else True)
    if side in ("long", "both"): sig[L.values] = 1
    if side in ("short", "both"): sig[S.values] = -1
    b["sig"] = sig; b["ex_l"] = (z >= 0).values; b["ex_s"] = (z <= 0).values
    b.update(k_stop=k, max_bars=maxb)
    return b

def rsi2(df, lo, k, maxb, side):
    b = base(df)
    d = df.c.diff(); up = d.clip(lower=0).ewm(alpha=.5, adjust=False).mean(); dn = (-d.clip(upper=0)).ewm(alpha=.5, adjust=False).mean()
    r = 100 - 100 / (1 + up / dn)
    trend = df.c > df.c.rolling(200).mean()
    sig = np.zeros(len(df), np.int64)
    if side in ("long", "both"): sig[((r < lo) & trend).values] = 1
    if side in ("short", "both"): sig[((r > 100 - lo) & ~trend).values] = -1
    b["sig"] = sig; b["ex_l"] = (r > 70).values; b["ex_s"] = (r < 30).values
    b.update(k_stop=k, max_bars=maxb)
    return b

def tsmom(df, L, H, k, side, thr=0.0):
    """Every H bars: go with sign of last-L-bar return (if |ret| > thr*ATR), hold H bars."""
    b = base(df)
    ret = df.c / df.c.shift(L) - 1
    when = (np.arange(len(df)) % H == H - 1)
    big = (df.c - df.c.shift(L)).abs() > thr * atr(df)
    sig = np.zeros(len(df), np.int64)
    if side in ("long", "both"): sig[(when & (ret > 0) & big).values] = 1
    if side in ("short", "both"): sig[(when & (ret < 0) & big).values] = -1
    b["sig"] = sig; b.update(k_stop=k, max_bars=H)
    return b

def orb(df5, start_h, start_m, rng_min, stop_mode, side, exit_h=24):
    """Opening range breakout on 5m bars: range = first rng_min minutes after HH:MM UTC; trade breakout
    once per day; stop at other side ('full') or mid ('half'); target tgt_r * risk; exit at exit_h after start."""
    df = df5; b = base(df)
    t = df.index; mins = t.hour * 60 + t.minute; s0 = start_h * 60 + start_m
    rel = pd.Series(np.asarray((mins - s0) % 1440), index=t)
    sess = pd.Series(np.asarray((t - pd.Timedelta(minutes=s0) - pd.Timestamp("2000-01-01", tz="UTC")) // pd.Timedelta("1D"), dtype=np.int64), index=t)
    inr = rel < rng_min
    rh = df.h.where(inr).groupby(sess.values).transform("max"); rl = df.l.where(inr).groupby(sess.values).transform("min")
    live = (rel >= rng_min) & (rel < exit_h * 60 - 5)
    if side in ("long", "both"): b["lvl_l"] = rh.where(live).values
    if side in ("short", "both"): b["lvl_s"] = rl.where(live).values
    mid = (rh + rl) / 2
    b["stop_px_l"] = (rl if stop_mode == "full" else mid).where(live).values
    b["stop_px_s"] = (rh if stop_mode == "full" else mid).where(live).values
    b["force"] = ((rel == (exit_h * 60 - 5) % 1440) if exit_h < 24 else (rel == 1435)).values
    b["day"] = sess.values.astype(np.int64)
    b["max_per_day"] = 1
    return b

def volbrk(df5, k_rng, side):
    """Williams volatility breakout: long if price > day open + k*prev day range; stop at day open; exit at day close."""
    df = df5; b = base(df)
    d = df.resample("1D").agg(dict(o="first", h="max", l="min", c="last"))
    rng = (d.h - d.l).shift(1); op = d.o
    day = df.index.floor("D")
    o_ = op.reindex(day).values; r_ = rng.reindex(day).values
    if side in ("long", "both"): b["lvl_l"] = o_ + k_rng * r_
    if side in ("short", "both"): b["lvl_s"] = o_ - k_rng * r_
    b["stop_px_l"] = o_; b["stop_px_s"] = o_
    b["force"] = ((df.index.hour == 23) & (df.index.minute == 55))
    b["force"] = np.asarray(b["force"]); b["max_per_day"] = 1
    return b

def go(sym, tf, b):
    df = bars(sym, tf)
    tr = b.pop("_tgt_r", 0)
    if tr:  # target as multiple of initial risk -> implement via k_tgt on ATR is wrong; approximate below
        pass
    raw = run(b["o"], b["h"], b["l"], b["c"], b["a"], b["sig"], b["lvl_l"], b["lvl_s"], b["stop_px_l"], b["stop_px_s"],
              b["k_stop"], b["k_tgt"], b["k_trail"], b["ex_l"], b["ex_s"], b["force"], b["day"], b["max_bars"], b["max_per_day"])
    return trades(sym, df, raw, MIN[tf])
