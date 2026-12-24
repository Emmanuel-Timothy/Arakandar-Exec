"""Is the one promising turning-point result (EURGBP, 4h, swing confirmed by 3 ATR) robust? Neighbouring settings on every market,
then the same idea on H.10 daily closes 2018-06 .. 2026-12, years the minute data never saw."""
import json, os, sys
import numpy as np, pandas as pd
from engine import Market, summ, zigzag, common
WORK = os.environ.get("WORK", "/tmp/fxd/work"); out = []
def sig(b, k):
    D, A, B, C, _ = zigzag(*(b[c].to_numpy() for c in ("high", "low", "close", "atr")), k); i = np.flatnonzero(C)[1:]; i = i[i > 60]; return i, C[i], A[i]
for sym in ("EURUSD", "GBPUSD", "EURGBP", "AUDNZD", "XAUUSD"):
    M = Market(sym)
    for tf in (180, 240, 360, 480):
        b = M.bars(tf); c, a, e = b.close.to_numpy(), b.atr.to_numpy(), b.end.to_numpy()
        for k in (2.0, 2.5, 3.0, 3.5, 4.0):
            i, s, x = sig(b, k); d = s * (c[i] - x) + .1 * a[i]
            for r in (1.0, 2.0, 3.0): t = M.trade(e[i], s, c[i] - s * d, c[i] + s * r * d, 100 * tf); out.append(dict(sym=sym, tf=tf, k=k, tgt=r, **summ(t)))
d = pd.DataFrame(out); d.to_csv(f"{WORK}/swing_neighbours.csv", index=False)
print(d.groupby("sym").agg(cfgs=("R", "size"), share_pos=("R", lambda v: round((v > 0).mean(), 2)), med_R=("R", "median"), med_t=("R_t", "median")))
print(d[(d.tgt == 2)].pivot(index=["sym", "tf"], columns="k", values="R").to_string())
# unseen years, daily closes
h = pd.read_csv(os.environ.get("H10_CSV", "/mnt/project-files/data/fred/h10_daily.csv"), parse_dates=["Date"]).pivot_table(index="Date", columns="Country", values="Exchange rate")
P = {"EUR": 1 / h["Euro"], "GBP": 1 / h["United Kingdom"], "AUD": 1 / h["Australia"], "NZD": 1 / h["New Zealand"], "USD": h["Euro"] * 0 + 1}
SP = {"EURGBP": 1.7e-4, "EURUSD": 1.1e-4, "GBPUSD": 1.2e-4, "AUDNZD": 2.3e-4}; o2 = []
for sym, sp in SP.items():
    p = (P[sym[:3]] / P[sym[3:]]).dropna()["2010":]; c = p.to_numpy(); atr = (p.diff().abs().ewm(span=14, adjust=False).mean() * 1.6).bfill().to_numpy()
    lo, sh = (x.fillna(.01).to_numpy() for x in common.swap_rates(sym, p.index)); dn = p.index.values.astype("datetime64[D]").astype(int)
    for k in (0.8, 1.0, 1.2, 1.5, 2.0):
        D, A, B, C, _ = zigzag(c, c, c, atr, k)
        for r in (1.0, 2.0, 3.0):
            rows = []; free = 0
            for i in np.flatnonzero(C)[1:]:
                e = i + 1
                if e < free or e >= len(c) - 1: continue
                s = C[i]; dist = s * (c[i] - A[i]) + .1 * atr[i]; st, tg = c[i] - s * dist, c[i] + s * r * dist
                if s * (c[e] - st) <= 0 or s * (tg - c[e]) <= 0: continue
                x = e + 1
                while x < min(e + 17, len(c) - 1) and s * (c[x] - st) > 0 and s * (tg - c[x]) > 0: x += 1
                g = s * (c[x] - c[e]); rows.append((p.index[e], c[e], s * (c[e] - st), g, g - c[e] * sp - (dn[x] - dn[e]) * c[e] * (lo if s > 0 else sh)[e] / 365)); free = x + 1
            t = pd.DataFrame(rows, columns="t px risk gross net".split())
            o2.append(dict(sym=sym, k=k, tgt=r, **{f"old_{a}": v for a, v in summ(t[t.t < "2018-06-12"]).items()}, **{f"new_{a}": v for a, v in summ(t[t.t >= "2018-06-12"]).items()}))
q = pd.DataFrame(o2); q.to_csv(f"{WORK}/swing_daily.csv", index=False); print(q[q.tgt == 2][["sym", "k", "old_n", "old_R", "old_R_t", "new_n", "new_R", "new_R_t", "new_gR"]].to_string())
print(q.groupby("sym").agg(old_pos=("old_R", lambda v: (v > 0).mean()), new_pos=("new_R", lambda v: (v > 0).mean()), new_med=("new_R", "median")))
