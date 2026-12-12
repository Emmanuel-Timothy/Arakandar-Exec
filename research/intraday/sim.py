"""Intraday research engine: one position per coin, stop-based exits, pessimistic intrabar order."""
import numpy as np, pandas as pd, numba as nb
import os
D = os.environ.get("INTRADAY_DATA", "data/intraday/")  
_cache = {}
def bars(sym, tf):
    k = (sym, tf)
    if k not in _cache:
        df = pd.read_pickle(f"{D}{sym}_5m.pkl")
        if tf != "5min":
            df = df.resample(tf, label="left", closed="left").agg(dict(o="first", h="max", l="min", c="last", qv="sum")).dropna()
        _cache[k] = df
    return _cache[k]

def atr(df, n=14):
    pc = df.c.shift()
    tr = np.maximum(df.h - df.l, np.maximum((df.h - pc).abs(), (df.l - pc).abs()))
    return tr.ewm(alpha=1 / n, adjust=False).mean()

@nb.njit(cache=True)
def run(o, h, l, c, a, sig, lvl_l, lvl_s, stop_px_l, stop_px_s, k_stop, k_tgt, k_trail,
        ex_l, ex_s, force, day, max_bars, max_per_day):
    """sig[i]=+1/-1 at close i -> market entry at open i+1. lvl_l/lvl_s: stop-entry levels valid in bar i.
    Stop: explicit stop_px_* (if not nan) else entry -/+ k_stop*atr[i-1]. Returns trade rows."""
    n = len(o); out = np.empty((n // 2 + 10, 8)); m = 0
    pos = 0; sdi = 0.0; ep = 0.0; sp = 0.0; tp = np.nan; ei = 0; ext = 0.0; ae = 0.0; cnt = 0; dcur = -1; eslip = 0.0
    for i in range(1, n):
        if day[i] != dcur:
            dcur = day[i]; cnt = 0
        if pos == 0:
            d = 0; px = 0.0; typ = 0.0
            if sig[i - 1] != 0 and cnt < max_per_day:
                d = sig[i - 1]; px = o[i]; typ = 0.0
            elif cnt < max_per_day:
                if not np.isnan(lvl_l[i]) and h[i] >= lvl_l[i]:
                    d = 1; px = max(lvl_l[i], o[i]); typ = 1.0
                elif not np.isnan(lvl_s[i]) and l[i] <= lvl_s[i]:
                    d = -1; px = min(lvl_s[i], o[i]); typ = 1.0
            if d != 0 and a[i - 1] > 0:
                pos = d; ep = px; ei = i; cnt += 1; ae = a[i - 1]; eslip = typ
                if d == 1:
                    sp = stop_px_l[i] if not np.isnan(stop_px_l[i]) else ep - k_stop * ae
                    tp = ep + k_tgt * ae if k_tgt > 0 else np.nan
                else:
                    sp = stop_px_s[i] if not np.isnan(stop_px_s[i]) else ep + k_stop * ae
                    tp = ep - k_tgt * ae if k_tgt > 0 else np.nan
                if (d == 1 and sp >= ep) or (d == -1 and sp <= ep):
                    pos = 0; continue
                ext = ep; sdi = abs(ep - sp) / ep
                # entry bar: check stop after a stop-entry fill (pessimistic), not target
                if typ == 1.0:
                    if (d == 1 and l[i] <= sp) or (d == -1 and h[i] >= sp):
                        out[m, 0] = ei; out[m, 1] = i; out[m, 2] = d; out[m, 3] = ep; out[m, 4] = sp
                        out[m, 5] = sdi
                        out[m, 6] = 1.0; out[m, 7] = eslip; m += 1; pos = 0
                        continue
                    if force[i]:
                        out[m, 0] = ei; out[m, 1] = i; out[m, 2] = d; out[m, 3] = ep; out[m, 4] = c[i]
                        out[m, 5] = sdi; out[m, 6] = 0.0; out[m, 7] = eslip; m += 1; pos = 0
                    continue
            if pos == 0:
                continue
        # in position (bar i fully after entry bar, or market entry at open of i)
        d = pos; xp = np.nan; xt = 0.0
        if d == 1:
            if o[i] <= sp: xp = o[i]; xt = 1.0
            elif l[i] <= sp: xp = sp; xt = 1.0
            elif not np.isnan(tp) and h[i] >= tp: xp = tp; xt = 2.0
        else:
            if o[i] >= sp: xp = o[i]; xt = 1.0
            elif h[i] >= sp: xp = sp; xt = 1.0
            elif not np.isnan(tp) and l[i] <= tp: xp = tp; xt = 2.0
        if np.isnan(xp):
            if force[i] or (max_bars > 0 and i - ei + 1 >= max_bars) or (d == 1 and ex_l[i]) or (d == -1 and ex_s[i]):
                xp = c[i]; xt = 0.0
        if not np.isnan(xp):
            out[m, 0] = ei; out[m, 1] = i; out[m, 2] = d; out[m, 3] = ep; out[m, 4] = xp
            out[m, 5] = sdi
            out[m, 6] = xt; out[m, 7] = eslip; m += 1; pos = 0
            continue
        if k_trail > 0:
            if d == 1:
                ext = max(ext, h[i]); sp = max(sp, ext - k_trail * ae)
            else:
                ext = min(ext, l[i]); sp = min(sp, ext + k_trail * ae)
    return out[:m]

# Costs (Binance USD-M futures VIP0): taker 0.05%/side; slippage per side by coin; stop fills slip 2x.
FEE = 0.0005
SLIP = {"BTCUSDT": 0.0002, "ETHUSDT": 0.0002, "SOLUSDT": 0.0004, "BNBUSDT": 0.0004, "XRPUSDT": 0.0004}
FUND_8H = 0.0001  # charged on every position regardless of side (conservative)

def trades(sym, df, raw, bar_minutes, init_stop_frac=None):
    t = pd.DataFrame(raw, columns=["ei", "xi", "d", "ep", "xp", "sd", "xt", "et"])
    if t.empty: return t
    s = SLIP[sym]
    t["gross"] = t.d * (t.xp / t.ep - 1)
    hold_h = (t.xi - t.ei + 1) * bar_minutes / 60
    t["cost"] = 2 * FEE + s * (1 + t.et) + s * (1 + (t.xt == 1)) + FUND_8H * hold_h / 8
    t["net"] = t.gross - t.cost
    t["sd"] = t.sd.clip(lower=1e-4)
    t["t_in"] = df.index[t.ei.astype(int)]; t["t_out"] = df.index[t.xi.astype(int)] + pd.Timedelta(minutes=bar_minutes)
    t["sym"] = sym; t["hold_h"] = hold_h
    return t

def portfolio(t, risk=0.01, cap_trade=2.0, cap_total=2.0, start="2020-01-01", end="2027-01-01", eq0=1.0):
    """Risk-per-trade sizing on current equity: notional = risk*E/stop_frac, capped per trade and in total.
    Equity marked at exits (intraday holds). Returns daily equity, gross P&L, cost P&L."""
    import heapq
    t = t[(t.t_in >= start) & (t.t_in < end)].sort_values("t_in")
    if t.empty: return None
    tin = t.t_in.values; tout = t.t_out.values; sd = t.sd.values; net = t.net.values; gr = t.gross.values; co = t.cost.values
    E = eq0; h = []; sized = []; used = 0.0; rt = []; re = []; tc = 0.0; tg = 0.0; seq = 0
    def close(x):
        nonlocal E, used, tc, tg
        _, _, nt, ne, g, c = x; E += nt * ne; used -= nt; tc += nt * c; tg += nt * g; rt.append(x[0]); re.append(E)
    for k in range(len(t)):
        while h and h[0][0] <= tin[k]: close(heapq.heappop(h))
        nt = min(risk * E / sd[k], cap_trade * E, max(0.0, cap_total * E - used))
        if nt <= 0: continue
        used += nt; seq += 1; heapq.heappush(h, (tout[k], seq, nt, net[k], gr[k], co[k])); sized.append((k, nt))
    while h: close(heapq.heappop(h))
    s = pd.Series(re, index=pd.to_datetime(rt, utc=True))
    s = s.groupby(s.index.floor("D")).last()
    idx = pd.date_range(pd.Timestamp(start, tz="UTC"), min(pd.Timestamp(end, tz="UTC"), pd.Timestamp("2026-12-11", tz="UTC")), freq="D")
    s = s.reindex(idx).ffill().fillna(eq0)
    portfolio.sized = (t, sized)
    return s, tg, tc

def stats(res, t, start, end):
    if res is None: return dict(cagr=np.nan, sharpe=np.nan)
    s, g, cst = res
    r = s.pct_change().fillna(0)
    yrs = len(s) / 365.25
    tt = t[(t.t_in >= start) & (t.t_in < end)]
    return dict(cagr=s.iat[-1] ** (1 / yrs) - 1, avg_day=r.mean(), maxdd=(s / s.cummax() - 1).min(),
                sharpe=r.mean() / r.std() * np.sqrt(365) if r.std() > 0 else 0, win=(tt.net > 0).mean(),
                tpd=len(tt) / (yrs * 365.25), cost_share=cst / g if g > 0 else np.inf,
                gross_bp=tt.gross.mean() * 1e4, cost_bp=tt.cost.mean() * 1e4, hold_h=tt.hold_h.mean(), n=len(tt))

def mtm(eq0=1.0, start="2020-01-01", end="2026-12-11"):
    """Daily mark-to-market equity from the last portfolio() call's sizing (hourly closes, costs at exit)."""
    t, sized = portfolio.sized
    pnl = {}
    for k, nt in sized:
        r = t.iloc[k]; px = bars(r.sym, "1h").c
        seg = px[(px.index >= r.t_in) & (px.index < r.t_out - pd.Timedelta(hours=1))]
        path = np.r_[r.ep, seg.values[1:] if len(seg) > 1 else [], r.xp]
        times = list(seg.index[1:]) + [r.t_out] if len(seg) > 1 else [r.t_out]
        rets = r.d * np.diff(path) / r.ep * nt
        days = pd.DatetimeIndex(times).floor("D")
        for dd, v in zip(days, rets): pnl[dd] = pnl.get(dd, 0.0) + v
        dd = r.t_out.floor("D"); pnl[dd] = pnl.get(dd, 0.0) - nt * r.cost
    idx = pd.date_range(pd.Timestamp(start, tz="UTC"), pd.Timestamp(end, tz="UTC"), freq="D")
    p = pd.Series(pnl).reindex(idx).fillna(0)
    return eq0 + p.cumsum()
