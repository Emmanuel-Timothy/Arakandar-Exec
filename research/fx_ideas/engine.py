"""Bar signals + 1-minute trade walk used by the Fibonacci, turning-point and range tests. Research only.

Every signal uses closed bars only and is acted on at the NEXT minute. Stops, targets and limit entries are walked on
1-minute high/low; if stop and target fall in the same minute the stop counts first. Costs: spread + stop slippage + swap."""
from __future__ import annotations
import glob, os, sys
import numpy as np, pandas as pd
from numba import njit
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "metals"))
os.environ.setdefault("RATES_CSV", "/mnt/project-files/data/rates/central_bank_decisions.csv")
import common
common.BANK["NZD"] = "rbnz"
DATA = os.environ.get("FX_TICKS", "/tmp/fxd/out")
SPREAD = {"EURUSD": 1.2e-4, "GBPUSD": 1.6e-4, "EURGBP": 1.5e-4, "AUDNZD": 2.5e-4, "XAUUSD": 0.30}   # retail, full spread
SLIP = {"XAUUSD": 0.10}                                                                         # extra on stops
MARK = {"XAUUSD": 0.025}                                                                        # yearly swap markup

def minutes(sym: str) -> pd.DataFrame:
    d = pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(f"{DATA}/{sym}_*_1m.parquet"))]).sort_index()
    d = d[~d.index.duplicated()]
    return d * (100.0 if sym == "XAUUSD" else 1.0)

def bars(m: pd.DataFrame, tf: int) -> pd.DataFrame:
    """tf-minute bars. `end` = index in m of the first minute AFTER the bar, where a signal can first be traded."""
    b = m[["open", "high", "low", "close"]].resample(f"{tf}min").agg(dict(open="first", high="max", low="min", close="last")).dropna()
    b["end"] = np.searchsorted(m.index.values, (b.index + pd.Timedelta(minutes=tf)).values)
    pc = b.close.shift(1); tr = np.maximum(b.high, pc) - np.minimum(b.low, pc)
    b["atr"] = tr.ewm(span=14, adjust=False).mean()
    return b

@njit(cache=True)
def zigzag(h, l, c, atr, k):
    """Causal swings. Per bar: dir of current leg, A = last confirmed swing point, B = running extreme, conf = +1/-1 on the
    bar where a low/high is first confirmed (price has come back k x ATR from the extreme)."""
    n = len(c); D = np.zeros(n, np.int64); A = np.full(n, np.nan); B = np.full(n, np.nan); C = np.zeros(n, np.int64); Bi = np.zeros(n, np.int64)
    d = 1; a = l[0]; b = h[0]; bi = 0
    for i in range(1, n):
        if d > 0:
            if h[i] > b: b = h[i]; bi = i
            if b - c[i] > k * atr[i]: C[i] = -1; a = b; b = l[i]; bi = i; d = -1
        else:
            if l[i] < b: b = l[i]; bi = i
            if c[i] - b > k * atr[i]: C[i] = 1; a = b; b = h[i]; bi = i; d = 1
        D[i] = d; A[i] = a; B[i] = b; Bi[i] = bi
    return D, A, B, C, Bi

@njit(cache=True)
def walk(o, h, l, day, wk, start, side, limit, expire, cancel, stop, target, hold, spread, slip, swl, sws, overlap):
    """Trades in time order; limit = nan -> market at start. Returns arrays: entry idx, exit idx, entry px, gross, net, why.
    why 1 stop 2 target 3 time. Prices are mid; the whole spread is charged once. A limit buy fills when the ASK touches it."""
    n = len(start); N = len(o); E = np.full(n, -1); X = np.full(n, -1); P = np.zeros(n); G = np.zeros(n); R = np.zeros(n); W = np.zeros(n, np.int64); free = 0
    hs = spread / 2
    for q in range(n):
        i = start[q]; s = side[q]
        if i < free and not overlap: continue
        if i >= N: break
        if np.isnan(limit[q]): e = o[i]
        else:
            e = np.nan; j = i
            while j < min(expire[q], N):
                lo = l[j] if s > 0 else -h[j]; op = s * o[j]; lim = s * limit[q] - hs   # mid level at which ask/bid touches the limit
                if lo <= lim: e = s * min(op, lim); i = j; break
                if s * cancel[q] <= (h[j] if s > 0 else -l[j]): break           # swing extreme passed first: order pulled
                j += 1
            if np.isnan(e): continue
        if s * (e - stop[q]) <= 0 or s * (target[q] - e) <= 0: continue
        x = np.nan; j = i; w = 0
        while j < min(i + hold[q], N):
            op = s * o[j]; lo = l[j] if s > 0 else -h[j]; hi = h[j] if s > 0 else -l[j]; st = s * stop[q] + hs; tg = s * target[q] + hs
            if j > i and op <= st: x = op; w = 1; break
            if lo <= st: x = st; w = 1; break                               # bid (long) touches the stop
            if hi >= tg and (j > i or np.isnan(limit[q])): x = min(tg, max(op, tg)); w = 2; break
            j += 1
        if w == 0: j = min(i + hold[q], N) - 1; x = s * o[j]; w = 3
        g = x - s * e; k = 0.0
        if day[j] > day[i]: k = (wk[j] - wk[i])                              # swap days (Wed x3 -> calendar nights)
        sw = k * e * (swl[day[i]] if s > 0 else sws[day[i]]) / 365.0
        E[q] = i; X[q] = j; P[q] = e; G[q] = g; R[q] = g - spread - (slip if w == 1 else 0.0) - sw; W[q] = w; free = j + 1
    return E, X, P, G, R, W

class Market:
    def __init__(self, sym: str):
        self.sym, self.m = sym, minutes(sym); m = self.m
        self.o, self.h, self.l = (m[c].to_numpy() for c in ("open", "high", "low"))
        d = (m.index + pd.Timedelta(hours=3)).floor("D"); u, self.day = np.unique(d.values, return_inverse=True)
        self.wk = ((d - pd.Timestamp("2000-01-01")).days).to_numpy().astype(float)
        if sym == "XAUUSD": common.MARKUP[sym] = 2.5
        common.MARKUP.setdefault(sym, 1.0)
        a, b = common.swap_rates(sym, pd.DatetimeIndex(u)); self.swl, self.sws = a.fillna(.01).to_numpy(), b.fillna(.01).to_numpy()
        self.spread, self.slip = SPREAD[sym], SLIP.get(sym, 2e-5); self.b = {}
    def bars(self, tf):
        if tf not in self.b: self.b[tf] = bars(self.m, tf)
        return self.b[tf]
    def trade(self, start, side, stop, target, hold, limit=None, expire=None, cancel=None, overlap=False) -> pd.DataFrame:
        n = len(start); f = lambda v, t=float: np.ascontiguousarray(np.broadcast_to(np.asarray(v, t), n))
        lim = f(np.nan if limit is None else limit); ex = f(0 if expire is None else expire, np.int64)
        E, X, P, G, R, W = walk(self.o, self.h, self.l, self.day, self.wk, f(start, np.int64), f(side, np.int64), lim, ex, f(np.nan if cancel is None else cancel), f(stop), f(target), f(hold, np.int64), self.spread, self.slip, self.swl, self.sws, overlap)
        k = E >= 0; ix = self.m.index
        return pd.DataFrame(dict(t=ix[E[k]], x=ix[X[k]], side=np.asarray(side)[k], px=P[k], risk=np.abs(P[k] - f(stop)[k]), gross=G[k], net=R[k], why=W[k], q=np.flatnonzero(k)))

def summ(t: pd.DataFrame) -> dict:
    if len(t) < 5: return dict(n=len(t))
    r, g = t.net / t.risk, t.gross / t.risk; q = lambda x, d=3: round(float(x), d)
    return dict(n=len(t), win=q((t.net > 0).mean()), R=q(r.mean()), R_t=q(r.mean() / r.std() * np.sqrt(len(r)), 2), gR=q(g.mean()), gR_t=q(g.mean() / g.std() * np.sqrt(len(g)), 2),
                bp=q((t.net / t.px).mean() * 1e4, 2), gbp=q((t.gross / t.px).mean() * 1e4, 2))
