"""FX carry study (research only, needs pandas): is G10 carry, or AUD/JPY carry, worth building?

  python research/fx_carry_study.py --h10 data/fred/h10_daily.csv --rates decisions.csv

Data
  --h10    Fed H.10 daily noon rates (python -m fluyt.backtest import-fred keeps the raw copy;
           columns Date,Country,Exchange rate; every rate is foreign units per USD).
  --rates  Central-bank policy-rate decisions since 2008: github.com/Interest-Rate-Decision/
           central-bank-interest-rates data/decisions.csv (bank,date,rate,...). Spot-checked against
           known rates (Fed 5.50 Aug 2023, ECB -0.50 2019, BoJ -0.10 2016-24, RBA 4.35 2024, ...).
           A rate applies from the day after the decision.

Model
  G10 basket: the 9 currencies vs USD plus USD itself, ranked by policy rate each day; long the top
  `ntop`, short the bottom `ntop` (USD can be either end), each sized to target_vol / sqrt(2 ntop)
  by its 60-day vol, rebalanced weekly. Daily P&L = spot move + rate differential accrued per
  calendar day (the swap a broker pays/charges) - financing markup on gross notional (retail
  brokers keep a spread around the benchmark; OANDA's is about 1-2.5% a year) - half-spread on
  turnover (1.5 bp, 3 bp NOK/SEK). Optional trend filter: hold a leg only when its own `lb`-day
  return agrees.
  AUD/JPY alone: long whenever the RBA rate is above the BoJ rate (always, since 2008).

Result (2008-03 .. 2026-12, run 2026-12-12): basket Sharpe 0.18 with no markup, -0.07 at 1%,
-0.32 at 2%; trend filters make it worse; 2015-2026 negative. AUD/JPY at 1% markup: Sharpe 0.18,
-25% in 2008. Verdict: not worth building for a retail account.
"""
from __future__ import annotations

import argparse
import math

import pandas as pd

COUNTRY = {"AUD": "Australia", "EUR": "Euro", "NZD": "New Zealand", "GBP": "United Kingdom",
           "CAD": "Canada", "CHF": "Switzerland", "JPY": "Japan", "NOK": "Norway", "SEK": "Sweden"}
BANK = {"USD": "fed", "AUD": "rba", "EUR": "ecb", "NZD": "rbnz", "GBP": "boe", "CAD": "boc",
        "CHF": "snb", "JPY": "boj", "NOK": "norges", "SEK": "riksbank"}


def stats(pr: pd.Series, ann: int = 260) -> dict[str, float]:
    pr = pr.dropna()
    eq = (1 + pr).cumprod()
    yrs = len(pr) / ann
    sd = pr.std()
    dd = float((1 - eq / eq.cummax()).max())
    return {"cagr_pct": round((eq.iloc[-1] ** (1 / yrs) - 1) * 100, 2), "vol_pct": round(sd * math.sqrt(ann) * 100, 1),
            "sharpe": round(pr.mean() / sd * math.sqrt(ann), 2) if sd > 0 else float("nan"),
            "max_dd_pct": round(dd * 100, 1)}


def load(h10: str, rates: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    h = pd.read_csv(h10, parse_dates=["Date"]).pivot_table(index="Date", columns="Country", values="Exchange rate")
    spot = pd.DataFrame({c: 1 / h[n] for c, n in COUNTRY.items()}).loc["2007-06-01":].ffill()  # USD per unit
    spot = spot[spot.index.dayofweek < 5]
    d = pd.read_csv(rates, parse_dates=["date"])
    out = {}
    for c, b in BANK.items():
        x = d[d.bank == b].copy()
        x["eff"] = x.date + pd.Timedelta(days=1)
        x = x.drop_duplicates("eff", keep="last").set_index("eff").rate
        out[c] = x.reindex(spot.index.union(x.index).unique().sort_values()).ffill().reindex(spot.index)
    return spot, pd.DataFrame(out) / 100


def basket(spot: pd.DataFrame, rt: pd.DataFrame, ntop: int = 3, markup: float = 0.0, lb: int | None = None,
           tv: float = 0.10) -> pd.Series:
    diff = rt[spot.columns].sub(rt["USD"], axis=0)
    full = diff.assign(USD=0.0)
    rk, n = full.rank(axis=1, ascending=False), full.notna().sum(axis=1)
    sig = pd.DataFrame(0.0, index=spot.index, columns=spot.columns)
    sig[rk[spot.columns].le(ntop)] = 1.0
    sig[rk[spot.columns].gt(n.values[:, None] - ntop)] = -1.0
    sig = sig.where(diff.notna(), 0.0)
    if lb:
        sig = sig.where(sig == (spot / spot.shift(lb) - 1).apply(lambda s: s.map(lambda v: (v > 0) - (v < 0))), 0.0)
    vol = spot.apply(lambda s: s.map(math.log)).diff().rolling(60).std() * math.sqrt(260)
    w = (sig * tv / math.sqrt(2 * ntop) / vol).resample("W-FRI").last().reindex(spot.index).ffill().fillna(0)
    days = spot.index.to_series().diff().dt.days.fillna(1)
    spread = pd.Series({c: 3e-4 if c in ("NOK", "SEK") else 1.5e-4 for c in spot.columns})
    held = w.shift(1)
    return ((held * spot.pct_change()).sum(axis=1) + (held * diff.shift(1).fillna(0)).sum(axis=1) * days / 365
            - held.abs().sum(axis=1) * markup * days / 365 - (w.diff().abs() * spread).sum(axis=1))


def audjpy(spot: pd.DataFrame, rt: pd.DataFrame, markup: float = 0.01, tv: float = 0.10) -> pd.Series:
    x = spot["AUD"] / spot["JPY"]
    diff = rt["AUD"] - rt["JPY"]
    vol = x.map(math.log).diff().rolling(60).std() * math.sqrt(260)
    w = ((diff > 0) * tv / vol).resample("W-FRI").last().reindex(spot.index).ffill().fillna(0)
    days = spot.index.to_series().diff().dt.days.fillna(1)
    return w.shift(1) * (x.pct_change() + (diff.shift(1) - markup) * days / 365) - w.diff().abs() * 1.5e-4


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--h10", required=True)
    ap.add_argument("--rates", required=True)
    a = ap.parse_args()
    spot, rt = load(a.h10, a.rates)
    start = "2008-03-01"
    for lb in (None, 63, 252):
        for mk in (0.0, 0.01, 0.02):
            print(f"G10 carry trend_filter={lb} markup={mk:.0%}", stats(basket(spot, rt, markup=mk, lb=lb).loc[start:]))
    for lo, hi in (("2008-03-01", "2014-12-31"), ("2015-01-01", "2019-12-31"), ("2020-01-01", None)):
        print(f"G10 carry markup=1% {lo}..{hi or 'end'}", stats(basket(spot, rt, markup=0.01).loc[lo:hi]))
    pr = audjpy(spot, rt)
    print("AUD/JPY carry markup=1%", stats(pr.loc[start:]), "2008:", stats(pr.loc[start:"2008-12-31"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
