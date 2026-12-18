"""Shared data + cost model for the cross-sectional FX study (research only, needs pandas).

Data: Fed H.10 daily noon rates (project files data/fred/h10_daily.csv) and central-bank policy
rates (project files data/rates/central_bank_decisions.csv). Paths from $H10_CSV / $RATES_CSV.
"""
from __future__ import annotations
import math, os
import numpy as np, pandas as pd

H10 = os.environ.get("H10_CSV", "data/fred/h10_daily.csv")
RATES = os.environ.get("RATES_CSV", "data/rates/central_bank_decisions.csv")
COUNTRY = {"EUR": "Euro", "JPY": "Japan", "GBP": "United Kingdom", "CHF": "Switzerland", "AUD": "Australia",
           "NZD": "New Zealand", "CAD": "Canada", "SEK": "Sweden", "NOK": "Norway"}
USD_PER_UNIT = {"EUR", "GBP", "AUD", "NZD"}          # H.10 quotes these as USD per unit, the rest per USD
BANK = {"USD": "fed", "EUR": "ecb", "JPY": "boj", "GBP": "boe", "CHF": "snb", "AUD": "rba", "NZD": "rbnz",
        "CAD": "boc", "SEK": "riksbank", "NOK": "norges"}
# Gaps in the decisions file, filled from the banks' own published histories (effective dates).
EARLY = {"ecb": {"2008-01-01": 3.0, "2008-07-09": 3.25, "2008-10-08": 2.75, "2008-12-10": 2.0, "2009-01-21": 1.0,
                 "2009-03-11": 0.5, "2009-04-08": 0.25, "2011-04-13": 0.5, "2011-07-13": 0.75, "2011-11-09": 0.5,
                 "2011-12-14": 0.25, "2012-07-11": 0.0, "2014-06-11": -0.1, "2014-09-10": -0.2},
         "norges": {"2008-01-01": 5.25, "2008-06-26": 5.75, "2008-10-16": 5.25, "2008-10-30": 4.75,
                    "2008-12-18": 3.0, "2009-02-05": 2.5, "2009-03-26": 2.0, "2009-05-07": 1.5, "2009-06-18": 1.25,
                    "2009-10-29": 1.5, "2009-12-17": 1.75, "2010-05-06": 2.0},
         "riksbank": {"2008-01-01": 4.0, "2008-02-14": 4.25, "2008-09-04": 4.75}}
# Retail half-spreads in basis points (about 1-1.5 pip majors, 30-40 pip SEK/NOK full spread).
HALF_SPREAD_BP = {"EUR": 0.5, "JPY": 0.7, "GBP": 0.8, "CHF": 1.0, "AUD": 0.8, "NZD": 1.2, "CAD": 0.8,
                  "SEK": 2.5, "NOK": 2.5}
CCY = list(COUNTRY)


def spot(start: str = "1999-01-04") -> pd.DataFrame:
    """USD value of one unit of each currency, weekdays, forward-filled over holidays."""
    h = pd.read_csv(H10, parse_dates=["Date"]).pivot_table(index="Date", columns="Country", values="Exchange rate")
    s = pd.DataFrame({c: (h[n] if c in USD_PER_UNIT else 1 / h[n]) for c, n in COUNTRY.items()})
    s = s.loc[start:]
    return s[s.index.dayofweek < 5].ffill()


def rates(index: pd.DatetimeIndex) -> pd.DataFrame:
    """Policy rate (decimal) per currency incl. USD; a decision applies from the next day."""
    d = pd.read_csv(RATES, parse_dates=["date"])
    out = {}
    for c, b in BANK.items():
        x = d[(d.bank == b) & d.rate.notna()].copy(); x["eff"] = x.date + pd.Timedelta(days=1)
        x = x.drop_duplicates("eff", keep="last").set_index("eff").rate
        if b in EARLY:
            e = pd.Series(EARLY[b]); e.index = pd.to_datetime(e.index)
            x = pd.concat([e[e.index < x.index.min()], x])
        out[c] = x.reindex(x.index.union(index)).ffill().reindex(index)
    return pd.DataFrame(out) / 100


def backtest(w: pd.DataFrame, px: pd.DataFrame, rt: pd.DataFrame | None, markup: float = 0.01,
             spread_mult: float = 1.0, lag: int = 1) -> pd.DataFrame:
    """Daily P&L of holding weights w (fraction of equity, + = long the currency vs USD).

    Weights known at the close of day t are traded at the close of day t+lag (no look-ahead).
    P&L = w * spot return + w * (r_ccy - r_usd) * days/365 - |w| * markup * days/365 - turnover * half-spread.
    The markup is charged on every leg vs USD (conservative: a cross like AUD/JPY would pay it once).
    rt=None gives spot only (no swaps, no markup) for the pre-2008 check.
    """
    w = w.reindex(px.index).ffill().fillna(0.0).shift(lag).fillna(0.0)
    ret = px.pct_change().fillna(0.0)
    days = pd.Series(px.index, index=px.index).diff().dt.days.fillna(1).to_numpy()[:, None]
    hs = pd.Series(HALF_SPREAD_BP)[px.columns].to_numpy() / 1e4 * spread_mult
    held = w.shift(1).fillna(0.0)                  # position over (t-1, t]
    spot_pnl = (held * ret).sum(1)
    if rt is not None:
        diff = rt[px.columns].sub(rt["USD"], axis=0).shift(1).fillna(0.0)
        carry = (held * diff * days / 365).sum(1)
        fin = (held.abs() * markup * days / 365).sum(1)
    else:
        carry = fin = spot_pnl * 0
    cost = ((w - held).abs() * hs).sum(1)
    net = spot_pnl + carry - fin - cost
    return pd.DataFrame({"spot": spot_pnl, "carry": carry, "fin": fin, "cost": cost, "net": net,
                         "gross_lev": held.abs().sum(1)})


def stats(r: pd.Series, ann: int = 261) -> dict:
    r = r.dropna()
    if len(r) < 20 or r.std() == 0:
        return {"cagr%": float("nan"), "vol%": float("nan"), "sharpe": float("nan"), "maxdd%": float("nan")}
    eq = (1 + r).cumprod(); yrs = len(r) / ann
    yr = (1 + r).groupby(r.index.year).prod() - 1
    return {"cagr%": round((eq.iloc[-1] ** (1 / yrs) - 1) * 100, 2), "vol%": round(r.std() * math.sqrt(ann) * 100, 1),
            "sharpe": round(r.mean() / r.std() * math.sqrt(ann), 2),
            "maxdd%": round(float((1 - eq / eq.cummax()).max()) * 100, 1),
            "worst_yr%": round(float(yr.min()) * 100, 1), "pos_yrs": f"{int((yr > 0).sum())}/{len(yr)}"}


def vol_scale(w: pd.DataFrame, px: pd.DataFrame, target: float = 0.08, max_lev: float = 1.5,
              win: int = 63) -> pd.DataFrame:
    """Scale a raw weight book to a target annual vol using trailing covariance, gross leverage <= max_lev."""
    ret = px.pct_change()
    out = w.copy() * np.nan
    for t in w.dropna(how="all").index:
        i = px.index.get_loc(t)
        if i < win:
            continue
        cov = ret.iloc[i - win + 1:i + 1].cov().to_numpy() * 261
        x = w.loc[t].fillna(0.0).to_numpy()
        v = math.sqrt(max(x @ cov @ x, 1e-12))
        k = target / v
        g = np.abs(x).sum() * k
        if g > max_lev:
            k *= max_lev / g
        out.loc[t] = x * k
    return out
