import itertools, sys, pickle, numpy as np, pandas as pd
from multiprocessing import Pool
from sim import *; from strats import *
COINS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"]
DEV = ("2020-01-01", "2023-01-01"); HO = ("2023-01-01", "2026-12-12")
def configs():
    for tf, N, k, tr, mb, f, sd in itertools.product(["15min", "1h"], [12, 24, 48, 96], [1, 2, 3], [0, 2], [1, 4], [False, True], ["both", "long"]):
        yield ("donchian", tf, (N, k, tr, N * mb, f, sd))
    for tf, n, zt, k, mb, f, sd in itertools.product(["5min", "15min", "1h"], [20, 50], [2, 2.5, 3], [2, 3], [12, 48], [False, True], ["both", "long"]):
        yield ("meanrev", tf, (n, zt, k, mb, f, sd))
    for tf, lo, k, mb, sd in itertools.product(["15min", "1h"], [5, 10, 20], [2, 3, 5], [12, 48], ["long", "both"]):
        yield ("rsi2", tf, (lo, k, mb, sd))
    for tf, L, H, k, sd in itertools.product(["15min", "1h"], [4, 12, 24, 48], [4, 12, 24], [2, 4], ["both", "long"]):
        yield ("tsmom", tf, (L, H, k, sd))
    for (sh, sm), rg, st, sd, ex in itertools.product([(0, 0), (8, 0), (13, 30), (14, 30)], [15, 30, 60, 120], ["full", "half"], ["both", "long"], [4, 8, 24]):
        yield ("orb", "5min", (sh, sm, rg, st, sd, ex))
    for kr, sd in itertools.product([0.3, 0.4, 0.5, 0.6, 0.7, 0.8], ["long", "both"]):
        yield ("volbrk", "5min", (kr, sd))
F = dict(donchian=donchian, meanrev=meanrev, rsi2=rsi2, tsmom=tsmom, orb=orb, volbrk=volbrk)
def one(cfg):
    fam, tf, p = cfg
    ts = [go(s, tf, F[fam](bars(s, tf), *p)) for s in COINS]
    row = dict(fam=fam, tf=tf, p=p)
    ts = [x for x in ts if len(x)]
    if not ts: return row
    t = pd.concat(ts, ignore_index=True)
    for nm, (a, b) in (("dev", DEV), ("ho", HO)):
        st = stats(portfolio(t, 0.005, 2, 3, a, b), t, a, b) if len(t) else {}
        row.update({f"{nm}_{k}": v for k, v in st.items()})
    return row
if __name__ == "__main__":
    cf = list(configs()); print(len(cf), flush=True)
    rows = []
    with Pool(4) as pool:
        for i, r in enumerate(pool.imap_unordered(one, cf, chunksize=4)):
            rows.append(r)
            if i % 100 == 0: print(i, flush=True)
    df = pd.DataFrame(rows); df.to_pickle("grid.pkl"); print("done")
