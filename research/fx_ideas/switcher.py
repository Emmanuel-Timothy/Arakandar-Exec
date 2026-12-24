"""Condition switcher: detect the market condition from past closes only, run the strategy that fits it, stay out otherwise.
python switcher.py out.json   (daily, 8 pairs, 1999-2026, then 4-hour bars from ticks if they are there). Research only.

Everything below was fixed before looking at results; the strategies use textbook settings and are not tuned.
Strategies   range: fade 2 sd from the 50-bar mean, target the mean, stop 3 sd | trend: 55-bar breakout, trailing stop 4 v
             fib: with the 50-bar trend, buy the 50-78.6% pullback of the last swing, stop at the swing start, target its end
             turn: confirmed turning point (price back 4 v from an extreme), stop at the extreme, target 2 x risk     (v = sd of 20 bar changes)
Conditions   main: stretched (|z200| > 2), else by efficiency ratio of 50 bars against its own last 750 bars: sideways (lowest third), trending
             (highest third), mixed. Alternatives: er (3 thirds only), er_vol (thirds x calm/wild 20-bar volatility).
             slow (added after the first run): as main but with a 200-bar ratio, because a 50% pullback almost never happens while the 50-bar ratio is high.
Switchers    logic: sideways->range, trending->fib or trend, stretched->turn, mixed->nothing (no fitting at all)
             learned: every 1 January, per condition, the strategy with the best average on ALL earlier closed trades; none if that is <= 0 or < 30 trades
Controls     every fixed map (5^conditions), a new random map every year, and the learned switcher with the condition labels shifted in time.
Trades enter at the next close; stops fill at the close that breaks them. Costs: spread + swaps (rate difference + 1%/yr). Swap rates before 2008 are approximate."""
from __future__ import annotations
import itertools, json, sys
import numpy as np, pandas as pd
from numba import njit
from engine import DATA, common
import glob, os
H10 = os.environ.get("H10_CSV", "/mnt/project-files/data/fred/h10_daily.csv")
SP = {"EURGBP": 1.7, "AUDNZD": 2.0, "EURUSD": 1.1, "GBPUSD": 1.2, "AUDUSD": 2.0, "NZDUSD": 2.5, "USDJPY": 1.3, "EURJPY": 1.6}   # full spread, bp
OLD = {"USD": [5.0, 6.2, 3.9, 1.7, 1.1, 1.35, 3.2, 5.0, 5.0], "EUR": [2.7, 4.0, 4.3, 3.2, 2.3, 2.0, 2.0, 2.8, 3.85], "GBP": [5.3, 6.0, 5.1, 4.0, 3.7, 4.4, 4.65, 4.6, 5.5],
       "JPY": [.1, .1, .1, 0, 0, 0, 0, .1, .5], "AUD": [4.8, 6.0, 5.0, 4.6, 4.8, 5.25, 5.5, 5.8, 6.4], "NZD": [4.6, 6.1, 5.6, 5.4, 5.3, 5.8, 6.8, 7.25, 7.9]}  # yearly averages 1999-2007, from memory
ST = ["range", "trend", "fib", "turn"]; CN = {"main": ["sideways", "mixed", "trending", "stretched"], "er": ["sideways", "mixed", "trending"], "slow": ["sideways", "mixed", "trending", "stretched"], "er_vol": [f"{a}/{b}" for a in ("sideways", "mixed", "trending") for b in ("calm", "wild")]}
LOGIC = {"logic (fib in trends)": (0, -1, 2, 3), "logic (breakout in trends)": (0, -1, 1, 3)}

def daily(sym):
    d = pd.read_csv(H10, parse_dates=["Date"]).pivot_table(index="Date", columns="Country", values="Exchange rate")["1999-01-04":]
    P = {"EUR": 1 / d["Euro"], "GBP": 1 / d["United Kingdom"], "AUD": 1 / d["Australia"], "NZD": 1 / d["New Zealand"], "JPY": 1 / d["Japan"], "USD": d["Euro"] * 0 + 1}
    return P[sym[:3]] / P[sym[3:]]
def series(sym):
    return daily(sym).dropna()

def swaps(sym, ix):
    common.MARKUP.setdefault(sym, 1.0); u = pd.DatetimeIndex(ix.normalize().unique()); lo, sh = common.swap_rates(sym, u); d = (lo - .01).to_numpy().copy()
    for i, t in enumerate(u):
        if t.year < 2008: d[i] = (OLD[sym[3:]][t.year - 1999] - OLD[sym[:3]][t.year - 1999]) / 100
    s = pd.Series(d, u).ffill().bfill().reindex(ix.normalize()).to_numpy(); return s + .01, -s + .01

def conditions(p):
    """condition id per bar for each detector; -1 while there is not enough history. Uses closes up to and including the bar."""
    c = pd.Series(p.to_numpy())
    def third(n):
        er = (c - c.shift(n)).abs() / c.diff().abs().rolling(n).sum(); w = er.rolling(750, min_periods=250); a, b = w.quantile(1 / 3), w.quantile(2 / 3)
        return np.where(b.isna(), -1, np.where(er <= a, 0, np.where(er <= b, 1, 2)))
    th, sl = third(50), third(200); z = (c - c.rolling(200).mean()) / c.rolling(200).std()
    v = np.log(c).diff().rolling(20).std(); hi = (v > v.rolling(750, min_periods=250).median()).to_numpy()
    return dict(main=np.where(th < 0, -1, np.where(z.abs() > 2, 3, th)), slow=np.where(sl < 0, -1, np.where(z.abs() > 2, 3, sl)), er=th, er_vol=np.where(th < 0, -1, th * 2 + hi))

def signals(p):
    """(strategy, bar, side, stop, target; nan target = trailing stop). Known at the bar's close."""
    c = p.to_numpy(); s = pd.Series(c); m, sd = s.rolling(50).mean().to_numpy(), s.rolling(50).std().to_numpy(); v = s.diff().rolling(20).std().to_numpy(); q = (c - m) / sd; q1 = np.r_[np.nan, q[:-1]]; out = []
    for i in np.flatnonzero((q < -2) & (q1 >= -2) | (q > 2) & (q1 <= 2)): g = -1 if q[i] > 0 else 1; out.append((0, i, g, c[i] - g * 3 * sd[i], m[i]))
    hi, lo = s.rolling(55).max().shift(1).to_numpy(), s.rolling(55).min().shift(1).to_numpy(); up = np.where(c > hi, 1, np.where(c < lo, -1, 0))
    for i in np.flatnonzero((up != 0) & (up != np.r_[0, up[:-1]])): out.append((1, i, up[i], c[i] - up[i] * 4 * v[i], np.nan))
    d = 0; P = Q = np.nan; ext = c[20]; used = True; k0 = 21
    for i in range(k0, len(c)):
        k = 4 * v[i]
        if d >= 0 and c[i] > ext or d <= 0 and c[i] < ext:
            if d: ext = c[i]
        if d == 0: d = 1 if c[i] > ext + k else -1 if c[i] < ext - k else 0; ext = c[i] if d else ext; continue
        if d * (ext - c[i]) > k:                                     # leg in direction d ended at ext
            P, Q = Q, ext; d = -d; ext = c[i]; used = False
            out.append((3, i, d, Q, c[i] + 2 * (c[i] - Q)))
        if not used and P == P and i >= 50:
            g = -d; ret = (Q - c[i]) / (Q - P) if Q != P else np.nan   # pullback of the last completed leg P->Q
            if .5 <= ret <= .786 and g * (c[i] - c[i - 50]) > 0: out.append((2, i, g, P, Q)); used = True
    return out

@njit(cache=True)
def play(c, day, lo, sh, i, s, stop, tgt, trail, hold, sp):
    e = i + 1; n = len(c)
    if e >= n - 1 or s * (c[e] - stop) <= 0 or (trail == 0 and s * (tgt - c[e]) <= 0): return -1, 0., 0.
    risk = abs(c[i] - stop); x = e; best = c[e]          # sized at the signal, as the bot does
    while x < min(e + hold, n - 1):
        x += 1
        if s * (c[x] - stop) <= 0 or (trail == 0 and s * (c[x] - tgt) >= 0): break
        if trail > 0 and s * (c[x] - best) > 0: best = c[x]; stop = best - s * trail
    g = s * (c[x] - c[e]); sw = (day[x] - day[e]) * c[e] * (lo[e] if s > 0 else sh[e]) / 365
    return x, g / risk, (g - c[e] * sp - sw) / risk

def events(sym, k, p):
    """Every candidate trade of every strategy, taken alone."""
    c = p.to_numpy(float); ix = p.index; day = (ix.values.astype("datetime64[s]").astype(np.int64) // 86400).astype(float); lo, sh = swaps(sym, ix); cd = conditions(p); v = pd.Series(c).diff().rolling(20).std().to_numpy(); o = []
    for st, i, s, stop, tgt in signals(p):
        x, g, r = play(c, day, lo, sh, i, s, stop, 0. if tgt != tgt else tgt, 4 * v[i] if tgt != tgt else 0., 100 if st == 1 else 50, SP[sym] / 1e4)
        if x > 0 and cd["slow"][i] >= 0: o.append((k, st, i, x, ix[i + 1], ix[x], s, g, r, *(cd[n][i] for n in CN)))
    return pd.DataFrame(o, columns=["pair", "st", "i", "x", "t", "tx", "side", "g", "r", *CN])

@njit(cache=True)
def seq(pair, i, x, ok):
    """One position per pair, in time order."""
    keep = np.zeros(len(i), np.bool_); free = -1; pp = -1
    for q in range(len(i)):
        if pair[q] != pp: pp = pair[q]; free = -1
        if ok[q] and i[q] >= free: keep[q] = True; free = x[q]
    return keep

class Book:
    def __init__(s, ev, first_year):
        s.e = ev.sort_values(["pair", "i", "st"], kind="stable").reset_index(drop=True); e = s.e; s.y = e.t.dt.year.to_numpy(); s.yx = e.tx.dt.year.to_numpy(); s.st = e.st.to_numpy(); s.r = e.r.to_numpy(); s.g = e.g.to_numpy()
        s.a = [e[c].to_numpy(np.int64) for c in ("pair", "i", "x")]; s.years = np.arange(first_year, s.y.max() + 1); s.test = s.y >= first_year
    def run(s, ok): return seq(*s.a, ok & s.test)
    def fixed(s, cond, m): return s.run(np.asarray(m)[cond] == s.st)
    def yearly(s, cond, M):
        """M[year index, condition] -> strategy"""
        return s.run(M[np.clip(s.y - s.years[0], 0, None), cond] == s.st)
    def learn(s, cond, nc, minn=30):
        M = np.full((len(s.years), nc), -1)
        for a, y in enumerate(s.years):
            k = s.yx < y; n = np.bincount(cond[k] * 4 + s.st[k], minlength=nc * 4).reshape(nc, 4); m = np.bincount(cond[k] * 4 + s.st[k], s.r[k], minlength=nc * 4).reshape(nc, 4) / np.maximum(n, 1); m[n < minn] = -9; b = m.argmax(1); M[a] = np.where(m.max(1) > 0, b, -1)
        return M
    def stat(s, keep, lo=0, hi=9999):
        k = keep & (s.y >= lo) & (s.y <= hi); r = s.r[k]; n = len(r)
        if n < 3: return dict(n=n)
        mo = s.e.t[k].dt.to_period("Q").astype("int64").to_numpy(); u, j = np.unique(mo, return_inverse=True); z = np.bincount(j, r - r.mean())
        se = np.sqrt((z ** 2).sum()) / n; return dict(n=n, R=round(r.mean(), 3), gross=round(s.g[k].mean(), 3), t=round(r.mean() / se, 2), win=round((r > 0).mean(), 2), sumR=round(r.sum(), 1))

def study(evs, first, per, pairs):
    B = Book(evs, first); rng = np.random.default_rng(1); al = np.ones(len(B.y), bool); out = dict(rows=[], cells=[], maps={}, controls={})
    add = lambda name, k: out["rows"].append(dict(name=name, **{p: B.stat(k, *v) for p, v in per.items()}))
    for j, n in enumerate(ST): add(f"always {n}", B.run(B.st == j))
    for n, m in LOGIC.items(): add(n, B.fixed(B.e.main.to_numpy(), m)); add(n + ", slow", B.fixed(B.e.slow.to_numpy(), m))
    for det, names in CN.items():
        c = B.e[det].to_numpy(np.int64); nc = len(names); M = B.learn(c, nc); k = B.yearly(c, M); add(f"learned [{det}]", k); out["maps"][det] = {int(y): [ST[v] if v >= 0 else "-" for v in M[a]] for a, y in enumerate(B.years)}
        full = next(iter(per)); score = lambda k: B.stat(k, *per[full]); L = score(k)
        # controls
        R = [score(B.yearly(c, rng.integers(-1, 4, M.shape))) for _ in range(1000)]; f = lambda R, key: np.array([x.get(key, 0.) for x in R], float)
        S = []
        for _ in range(500):
            cc = c.copy()                                   # shift labels inside each pair: same mix and persistence, no information
            for p in np.unique(B.a[0]): w = np.flatnonzero(B.a[0] == p); cc[w] = np.roll(c[w], rng.integers(len(w) // 10, len(w) - len(w) // 10))
            S.append(score(B.yearly(cc, B.learn(cc, nc))))
        q = dict(learned=L, random_year_R=np.percentile(f(R, "R"), [5, 50, 95]).round(3).tolist(), beats_random=round(float((L.get("R", 0) > f(R, "R")).mean()), 3), shifted_R=np.percentile(f(S, "R"), [5, 50, 95]).round(3).tolist(), beats_shifted=round(float((L.get("R", 0) > f(S, "R")).mean()), 3))
        if nc <= 4:
            maps = list(itertools.product(range(-1, 4), repeat=nc)); mask = [B.fixed(c, m) for m in maps]; hv = list(per.values()); A = [B.stat(x, *hv[1]) for x in mask]; Z = [B.stat(x, *hv[2]) for x in mask]
            en = np.array([a["n"] >= 40 and z["n"] >= 40 for a, z in zip(A, Z)]); ra, rz = f(A, "R"), f(Z, "R"); q["fixed_maps"] = dict(n=int(en.sum()), pos1=round(float((ra[en] > 0).mean()), 3), pos2=round(float((rz[en] > 0).mean()), 3), both=round(float(((ra > 0) & (rz > 0))[en].mean()), 3), corr=round(float(np.corrcoef(ra[en], rz[en])[0, 1]), 2))
            b = max(np.flatnonzero(en), key=lambda i: ra[i]); q["best_first_half"] = dict(map=[ST[v] if v >= 0 else "-" for v in maps[b]], first=A[b], second=Z[b])
            b = max(np.flatnonzero(en), key=lambda i: score(mask[i])["R"]); q["hindsight_best"] = dict(map=[ST[v] if v >= 0 else "-" for v in maps[b]], **score(mask[b]))
        out["controls"][det] = q
        for a, nm in enumerate(names):
            for j, sn in enumerate(ST):
                w = (c == a) & (B.st == j); e = [(-9999, first - 1), *list(per.values())[1:]]; out["cells"].append(dict(det=det, cond=nm, st=sn, **{f"{l}": (lambda x: (len(x), round(float(x.mean()), 3) if len(x) else None))(B.r[w & (B.y >= lo) & (B.y <= hi)]) for l, (lo, hi) in zip(("before", *list(per)[1:]), e)}))
    if "EURGBP" in pairs:
        g = pairs.index("EURGBP"); m = (B.a[0] == g)
        for n, k in [("always range", B.run(B.st == 0)), *[(n, B.fixed(B.e.main.to_numpy(), v)) for n, v in LOGIC.items()], ("learned [main] on all pairs", B.yearly(B.e.main.to_numpy(np.int64), B.learn(B.e.main.to_numpy(np.int64), 4)))]:
            out["rows"].append(dict(name="EURGBP only: " + n, **{p: B.stat(k & m, *v) for p, v in per.items()}))
    return out

def show(o, per):
    for r in o["rows"]: print(f"{r['name']:46s}", *[f"| {p}: n {r[p]['n']:4d} R {r[p].get('R', float('nan')):+.3f} (gross {r[p].get('gross', float('nan')):+.3f}) t {r[p].get('t', float('nan')):+.2f}" for p in per])
    for d, q in o["controls"].items(): print(d, json.dumps(q, default=float)); print("  picks", {y: v for y, v in o["maps"][d].items() if y % 3 == 0})
    print(pd.DataFrame([c for c in o["cells"] if c["det"] in ("main", "slow")]).to_string())

if __name__ == "__main__":
    pairs = list(SP); per = {"2009-2026": (2009, 2026), "2009-2017": (2009, 2017), "2018-2026": (2018, 2026)}
    res = dict(daily=study(pd.concat([events(s, k, series(s)) for k, s in enumerate(pairs)]), 2009, per, pairs)); print("DAILY"); show(res["daily"], per)
    if glob.glob(f"{DATA}/EURUSD_*_1m.parquet"):
        from engine import Market
        p4 = ["EURGBP", "AUDNZD", "EURUSD", "GBPUSD"]; ev = []
        for k, s in enumerate(p4): b = Market(s).bars(240); ev.append(events(s, k, b.close))
        per = {"2013-2022": (2013, 2022), "2013-2015": (2013, 2015), "2016-2022": (2016, 2022)}; res["h4"] = study(pd.concat(ev), 2013, per, p4); print("\n4-HOUR"); show(res["h4"], per)
    if len(sys.argv) > 1: json.dump(res, open(sys.argv[1], "w"), default=float)
