"""Calendar / event effects on the USD vs the 9-currency basket (research only).

  H10_CSV=... RATES_CSV=... python research/fx_xs/calendar_effects.py

Basket return = mean daily return of the 9 currencies vs USD (+ = USD weaker), noon-to-noon (H.10).
Effects measured in-sample 1999-2012, then checked out of sample 2013-2026 with the same sign.
Cost of a 1-day trade on the basket: ~2 x 1.1 bp average half-spread, plus 1 day of 1%/yr markup.
"""
from __future__ import annotations
import numpy as np, pandas as pd
from common import spot, HALF_SPREAD_BP, CCY

px = spot("1999-01-04")
b = px.pct_change().mean(1).dropna() * 1e4            # bp
COST = 2 * np.mean(list(HALF_SPREAD_BP.values())) + 100 / 365   # bp per one-day round trip
idx = b.index
tdm = pd.Series(idx, idx).groupby(idx.to_period("M")).cumcount() + 1
tdm_end = pd.Series(idx, idx).groupby(idx.to_period("M")).cumcount(ascending=False) + 1
rates = pd.read_csv(__import__("common").RATES, parse_dates=["date"])
fomc = set(rates[rates.bank == "fed"].date)
feats = {"dow": idx.dayofweek, "tdm_first5": np.where(tdm <= 5, tdm, 0), "tdm_last5": np.where(tdm_end <= 5, -tdm_end, 0),
         "fomc_day": [1 if d in fomc else 0 for d in idx],
         "fomc_next": [1 if (d - pd.tseries.offsets.BDay(1)) in fomc else 0 for d in idx]}
rows = []
for f, v in feats.items():
    s = pd.Series(v, idx)
    for val in sorted(s.unique()):
        if f != "dow" and val == 0:
            continue
        m = s == val
        ins, oos = b[m & (idx.year <= 2012)], b[m & (idx.year > 2012)]
        t_in = ins.mean() / ins.std() * np.sqrt(len(ins))
        rows.append(dict(feature=f, value=val, n_in=len(ins), mean_in_bp=round(ins.mean(), 2), t_in=round(t_in, 2),
                         mean_oos_bp=round(oos.mean(), 2), t_oos=round(oos.mean() / oos.std() * np.sqrt(len(oos)), 2)))
r = pd.DataFrame(rows)
print(r.to_string(index=False))
print(f"\nround-trip cost per 1-day trade ~{COST:.1f} bp; an effect must beat this in absolute size")
sig = r[r.t_in.abs() >= 2]
print("\nin-sample |t|>=2:\n", sig.to_string(index=False))
