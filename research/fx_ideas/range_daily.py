"""Range trading on Fed H.10 daily closes 2009 to Dec 2026 (covers the years the minute data does not).
Fade z std from the N-day mean, exit at the mean, a stop at sz std beyond entry, or after N days. Trades at the NEXT close after the signal;
stops fill at the close that breaks them. AUDNZD and EURGBP are the idea; other pairs show whether 'linked economies' matter."""
import itertools, json, os, sys
import numpy as np, pandas as pd
from engine import common, summ
H10 = os.environ.get("H10_CSV", "/mnt/project-files/data/fred/h10_daily.csv"); SPLIT = pd.Timestamp("2018-01-01"); WORK = os.environ.get("WORK", "/tmp/fxd/work")
d = pd.read_csv(H10, parse_dates=["Date"]).pivot_table(index="Date", columns="Country", values="Exchange rate")
P = {"EUR": 1 / d["Euro"], "GBP": 1 / d["United Kingdom"], "AUD": 1 / d["Australia"], "NZD": 1 / d["New Zealand"], "JPY": 1 / d["Japan"], "USD": d["Euro"] * 0 + 1}
if P["EUR"].dropna().iloc[-1] < 0.9: raise SystemExit("check quote direction")
print({k: round(float(v.dropna().iloc[-1]), 4) for k, v in P.items()}, d.index[-1].date())
SP = {"AUDNZD": 2.0e-4, "EURGBP": 1.7e-4, "EURUSD": 1.1e-4, "GBPUSD": 1.2e-4, "AUDUSD": 2e-4, "NZDUSD": 2.5e-4, "USDJPY": 1.3e-4, "EURJPY": 1.6e-4}   # full spread, fraction of price

def run(sym, N, z, sz, rnd=None):
    p = (P[sym[:3]] / P[sym[3:]]).dropna()["2008-06-01":]; m, s = p.rolling(N).mean(), p.rolling(N).std(); q = ((p - m) / s).to_numpy(); c = p.to_numpy(); mm, sd = m.to_numpy(), s.to_numpy()
    common.MARKUP.setdefault(sym, 1.0); lo, sh = (x.fillna(.01).to_numpy() for x in common.swap_rates(sym, p.index)); days = p.index.values.astype("datetime64[D]").astype(int); out = []; i = N + 1
    rng = np.random.default_rng(rnd) if rnd is not None else None; prob = 0.0
    if rng is not None: prob = np.mean((np.abs(q[N + 1:]) > z) & (np.abs(q[N:-1]) <= z))
    while i < len(c) - 2:
        sig = (1 if q[i] < -z and q[i - 1] >= -z else -1 if q[i] > z and q[i - 1] <= z else 0) if rng is None else (rng.choice([-1, 1]) if rng.random() < prob * 1.5 else 0)
        if not sig: i += 1; continue
        e = i + 1; stop = c[e] - sig * sz * sd[i]; tgt = mm[i] if rng is None else c[e] + sig * z * sd[i]
        if sig * (tgt - c[e]) <= 0: i += 1; continue
        x = e + 1; w = 3
        while x < min(e + N, len(c) - 1):
            if sig * (c[x] - stop) <= 0: w = 1; break
            if sig * (c[x] - tgt) >= 0: w = 2; break
            x += 1
        g = sig * (c[x] - c[e]); sw = (days[x] - days[e]) * c[e] * (lo if sig > 0 else sh)[e] / 365
        out.append((p.index[e], sig, c[e], sz * sd[i], g, g - c[e] * SP[sym] - sw, w, x - e)); i = x + 1
    return pd.DataFrame(out, columns="t side px risk gross net why days".split())

rows = []
for sym, N, z, sz in itertools.product(SP, (20, 50, 100, 200), (1.5, 2.0, 2.5), (1.0, 2.0, 3.0)):
    t = run(sym, N, z, sz); r = pd.concat([run(sym, N, z, sz, k) for k in range(10)])
    rows.append(dict(sym=sym, N=N, z=z, sz=sz, ins=summ(t[t.t < SPLIT]), oos=summ(t[t.t >= SPLIT]), rand=dict(ins=summ(r[r.t < SPLIT]), oos=summ(r[r.t >= SPLIT])), days=float(t.days.mean()) if len(t) else None))
os.makedirs(WORK, exist_ok=True); json.dump(rows, open(f"{WORK}/range_daily.json", "w"), default=float)
for sym in SP:
    a = [r for r in rows if r["sym"] == sym]; ok = [r for r in a if r["ins"]["n"] >= 15 and r["oos"]["n"] >= 5]; b = max(ok, key=lambda r: r["ins"]["R"])
    pos = lambda k: np.mean([r[k].get("R", -1) > 0 for r in ok]); med = lambda k: np.median([r[k]["R"] for r in ok])
    print(sym, "cfgs", len(ok), "pos ins %.2f oos %.2f both %.2f" % (pos("ins"), pos("oos"), np.mean([r["ins"]["R"] > 0 and r["oos"]["R"] > 0 for r in ok])), "median R ins %.3f oos %.3f | rand oos %.3f" % (med("ins"), med("oos"), np.median([r["rand"]["oos"]["R"] for r in ok])), "| best", {k: b[k] for k in ("N", "z", "sz")}, b["ins"], b["oos"])
