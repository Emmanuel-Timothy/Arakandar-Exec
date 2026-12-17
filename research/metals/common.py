"""Shared loaders and cost model for the forex/metals research (research only, needs pandas+numba).

Data (none of it is committed; see README.md for where each comes from):
  $METALS_DATA/<SYM>_<YEAR>_1m.parquet  1-minute mid OHLC + bid/ask/spread built from Dukascopy-style
                                         ticks (github.com/FX-Data/FX-Data-<SYM>-DS, one branch a year)
  $METALS_DATA/PAXGUSDT_5m.pkl          Binance PAXG/USDT (1 token = 1 oz London gold), 2020-08..
  data/rates/central_bank_decisions.csv  policy rates since 2008 (project files)
"""
from __future__ import annotations
import glob, math, os
import numpy as np, pandas as pd

D = os.environ.get("METALS_DATA", "data/metals/")
RATES = os.environ.get("RATES_CSV", "data/rates/central_bank_decisions.csv")
SCALE = {"XAUUSD": 100.0, "XAGUSD": 100.0, "USDJPY": 100.0}  # these tick files store prices /100
BANK = {"USD": "fed", "EUR": "ecb", "GBP": "boe", "JPY": "boj", "AUD": "rba", "XAU": None, "XAG": None}
# The rates file has no ECB values before 2015-03; ECB deposit-facility rate changes (effective dates):
ECB_EARLY = {"2008-01-01": 3.0, "2008-07-09": 3.25, "2008-10-08": 2.75, "2008-12-10": 2.0, "2009-01-21": 1.0,
             "2009-03-11": 0.5, "2009-04-08": 0.25, "2011-04-13": 0.5, "2011-07-13": 0.75, "2011-11-09": 0.5,
             "2011-12-14": 0.25, "2012-07-11": 0.0, "2014-06-11": -0.1, "2014-09-10": -0.2}
MARKUP = {"XAUUSD": 2.5, "XAGUSD": 2.5, "EURUSD": 1.0, "GBPUSD": 1.0, "USDJPY": 1.0, "AUDUSD": 1.0}  # %/yr


def hourly(sym: str) -> pd.DataFrame:
    """Hourly mid OHLC with mean spread (price units), UTC index, weekend gaps dropped."""
    p = f"{D}{sym}_1h.parquet"
    if os.path.exists(p):
        return pd.read_parquet(p)
    if sym == "PAXGUSDT":
        m = pd.read_pickle(f"{D}PAXGUSDT_5m.pkl").rename(columns=dict(o="open", h="high", l="low", c="close"))
        m.index = m.index.tz_convert(None)
        m["spread"] = m.close * 3e-4          # assumed broker XAUUSD spread 3bp (Binance book not used)
    else:
        files = sorted(glob.glob(f"{D}{sym}_20??_1m.parquet"))
        m = pd.concat(pd.read_parquet(f) for f in files).sort_index()
        k = SCALE.get(sym, 1.0)
        for c in ("open", "high", "low", "close", "bid", "ask", "spread"):
            m[c] = m[c] * k
    h = m.resample("1h").agg(dict(open="first", high="max", low="min", close="last", spread="mean")).dropna()
    h.to_parquet(p)
    return h


def daily(sym: str) -> pd.Series:
    """Daily close at 21:00 UTC (the FX/metals day roll), from hourly bars."""
    h = hourly(sym)
    s = h.close.copy(); s.index = (s.index + pd.Timedelta(hours=3)).floor("D")   # bar opening 20:00 closes 21:00
    return s.groupby(level=0).last()


def policy_rates(index: pd.DatetimeIndex) -> pd.DataFrame:
    full = index
    index = pd.DatetimeIndex(index.unique()).sort_values()
    d = pd.read_csv(RATES, parse_dates=["date"])
    out = {}
    for c, b in BANK.items():
        if b is None:
            out[c] = pd.Series(0.0, index)   # metals: no lease rate (conservative for shorts)
            continue
        x = d[(d.bank == b) & d.rate.notna()].copy(); x["eff"] = x.date + pd.Timedelta(days=1)
        x = x.drop_duplicates("eff", keep="last").set_index("eff").rate
        if b == "ecb":
            early = pd.Series(ECB_EARLY); early.index = pd.to_datetime(early.index)
            x = pd.concat([early[early.index < x.index.min()], x])
        out[c] = x.reindex(x.index.union(index)).ffill().reindex(index)
    return (pd.DataFrame(out) / 100).reindex(full)


def swap_rates(sym: str, index: pd.DatetimeIndex) -> tuple[pd.Series, pd.Series]:
    """Yearly cost of holding 1 unit of notional long and short (positive = you pay), retail style:
    rate differential plus the broker's markup on both sides."""
    base, quote = sym[:3], sym[3:6]
    r = policy_rates(index)
    diff = r[quote] - r[base]                      # long base/short quote pays quote rate, earns base rate
    mk = MARKUP.get(sym, 2.5) / 100
    return diff + mk, -diff + mk


def stats(eq: pd.Series, ann: float = 365.25) -> dict:
    """eq: daily equity (calendar days). CAGR, max drawdown, Sharpe, worst calendar year."""
    eq = eq.dropna(); r = eq.pct_change().dropna()
    yrs = (eq.index[-1] - eq.index[0]).days / 365.25
    sd = r.std()
    yr = eq.groupby(eq.index.year).last() / eq.groupby(eq.index.year).first() - 1
    return {"cagr%": round((eq.iloc[-1] / eq.iloc[0]) ** (1 / max(yrs, 1e-9)) * 100 - 100, 2),
            "maxdd%": round(float((1 - eq / eq.cummax()).max()) * 100, 1),
            "sharpe": round(r.mean() / sd * math.sqrt(ann), 2) if sd > 0 else float("nan"),
            "worst_yr%": round(float(yr.min()) * 100, 1)}
