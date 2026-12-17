"""Gold slow trend on monthly prices, 1975-2026 (research only, needs pandas).

  python research/metals/gold_monthly.py --gold gold_monthly.csv

Data: github.com/datasets/gold-prices data/monthly.csv (LBMA/World Bank monthly average, USD/oz).
Monthly averages smooth the series, so a signal at month t trades at the month t+1 average with a one
month lag (no peeking). Costs: 0.05% per side on turnover; swap: long pays cash rate + 2.5%/yr,
short earns cash rate - 2.5%/yr (retail CFD style); cash rate = approx annual US fed funds average.
"""
from __future__ import annotations
import argparse, math
import pandas as pd

FED = {1975: 5.8, 1976: 5.0, 1977: 5.5, 1978: 7.9, 1979: 11.2, 1980: 13.4, 1981: 16.4, 1982: 12.3, 1983: 9.1,
       1984: 10.2, 1985: 8.1, 1986: 6.8, 1987: 6.7, 1988: 7.6, 1989: 9.2, 1990: 8.1, 1991: 5.7, 1992: 3.5,
       1993: 3.0, 1994: 4.2, 1995: 5.8, 1996: 5.3, 1997: 5.5, 1998: 5.4, 1999: 5.0, 2000: 6.2, 2001: 3.9,
       2002: 1.7, 2003: 1.1, 2004: 1.3, 2005: 3.2, 2006: 5.0, 2007: 5.0, 2008: 1.9, 2009: 0.2, 2010: 0.2,
       2011: 0.1, 2012: 0.1, 2013: 0.1, 2014: 0.1, 2015: 0.1, 2016: 0.4, 2017: 1.0, 2018: 1.8, 2019: 2.2,
       2020: 0.4, 2021: 0.1, 2022: 1.7, 2023: 5.0, 2024: 5.1, 2025: 4.2, 2026: 3.8}


def stats(r: pd.Series, ann: int = 12) -> dict:
    r = r.dropna(); eq = (1 + r).cumprod(); yrs = len(r) / ann; sd = r.std()
    return {"cagr%": round((eq.iloc[-1] ** (1 / yrs) - 1) * 100, 1), "vol%": round(sd * math.sqrt(ann) * 100, 1),
            "sharpe": round(r.mean() / sd * math.sqrt(ann), 2), "maxdd%": round((1 - eq / eq.cummax()).max() * 100, 1),
            "worst_yr%": round(((1 + r).groupby(r.index.year).prod().min() - 1) * 100, 1)}


def run(p: pd.Series, sig: pd.Series, lev: float = 1.0, markup: float = 2.5, fee: float = 0.0005) -> pd.Series:
    w = (sig * lev).shift(1)              # decided at end of month t, held over month t+1 (avg-to-avg)
    ret = p.pct_change()
    cash = pd.Series({d: FED.get(d.year, 3.0) for d in p.index}) / 100
    swap = (w.clip(lower=0) * (cash + markup / 100) - (-w).clip(lower=0) * (cash - markup / 100)) / 12
    return (w * ret - swap - w.diff().abs() * fee).loc["1976":]


def main() -> None:
    a = argparse.ArgumentParser(); a.add_argument("--gold", required=True); o = a.parse_args()
    g = pd.read_csv(o.gold); g.index = pd.to_datetime(g.Date); p = g.Price.loc["1973":]
    ret = p.pct_change(); vol = ret.rolling(12).std() * math.sqrt(12)
    rows = {"buy & hold (no swap)": ret.loc["1976":]}
    rows["buy & hold, CFD swap"] = run(p, pd.Series(1.0, p.index).shift(-1).fillna(1))
    for n in (6, 10, 12):
        mom = (p / p.shift(n) - 1)
        sma = p > p.rolling(n).mean()
        rows[f"long/flat {n}m momentum"] = run(p, (mom > 0).astype(float))
        rows[f"long/short {n}m momentum"] = run(p, mom.apply(lambda x: 1.0 if x > 0 else -1.0))
        rows[f"long/flat {n}m SMA"] = run(p, sma.astype(float))
    ens = sum((p / p.shift(n) > 1).astype(float) for n in (3, 6, 12)) / 3
    rows["long/flat 3/6/12 vote"] = run(p, ens)
    rows["vote, vol-target 15%"] = run(p, (ens * (0.15 / vol)).clip(upper=1.5))
    for k, r in rows.items():
        s = {"all": stats(r), "76-99": stats(r.loc[:"1999"]), "00-12": stats(r.loc["2000":"2012"]),
             "13-26": stats(r.loc["2013":])}
        print(f"{k:28s}", " | ".join(f"{p_}: {v['cagr%']:5.1f}%/yr dd {v['maxdd%']:4.1f} sh {v['sharpe']:4.2f}" for p_, v in s.items()))


if __name__ == "__main__":
    main()
