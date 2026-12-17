"""Daily trend portfolio: FX + gold + silver + oil (research only, needs pandas).

  METALS_DATA=... python research/metals/daily_trend.py --h10 h10_daily.csv --wti wti-daily.csv

Signal is the bot's TrendVolTarget rule (fluyt/strategies/trend_vol.py, PR #14) unchanged: mean of
sign(21/63/252-day return), sized to a 10%/yr book vol split equally (per-asset 10%/sqrt(N) over
60-day vol), 20% rebalance buffer, gross exposure capped at 1.5x equity (the bot's leverage cap),
1x per asset. Decided on day t's close, earns day t+1's move.

Costs: half-spread on every change in position (FX 1.5 bp, gold 1.5 bp, silver 9 bp, oil 4 bp;
gold/silver from the measured median tick spreads), plus swap accrued per calendar day: policy-rate
differential plus broker markup (FX 1%/yr, metals 2.5%/yr, oil 3%/yr) on both sides.
"""
from __future__ import annotations
import argparse, math
import numpy as np, pandas as pd
import common as c

HALF = {"EURUSD": 1.5, "GBPUSD": 1.5, "AUDUSD": 1.5, "USDJPY": 1.5, "XAUUSD": 1.5, "XAGUSD": 9.0, "WTI": 4.0}
COUNTRY = {"EUR": "Euro", "GBP": "United Kingdom", "AUD": "Australia", "JPY": "Japan"}


def load(h10: str, wti: str) -> pd.DataFrame:
    h = pd.read_csv(h10, parse_dates=["Date"]).pivot_table(index="Date", columns="Country", values="Exchange rate")
    px = pd.DataFrame({"EURUSD": 1 / h["Euro"], "GBPUSD": 1 / h["United Kingdom"], "AUDUSD": 1 / h["Australia"],
                       "USDJPY": h["Japan"]})
    o = pd.read_csv(wti, parse_dates=["Date"]).set_index("Date").Price
    px["WTI"] = o.where(o > 0)
    gold = pd.concat([c.daily("XAUUSD"), c.daily("PAXGUSDT").loc["2020-09-01":]])
    px["XAUUSD"] = gold
    px["XAGUSD"] = c.daily("XAGUSD")
    px = px[px.index.dayofweek < 5].sort_index()
    return px


def swap_frame(px: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    idx = px.index[px.index >= "2008-02-01"]
    L, S = {}, {}
    for s in px:
        if s == "WTI":
            L[s] = S[s] = pd.Series(0.03, px.index)
            continue
        lng, sht = c.swap_rates(s, idx)
        # before 2008 (no rate data): markup only
        mk = c.MARKUP.get(s, 2.5) / 100
        L[s] = lng.reindex(px.index).fillna(mk); S[s] = sht.reindex(px.index).fillna(mk)
    return pd.DataFrame(L), pd.DataFrame(S)


def run(px: pd.DataFrame, assets: list[str], tv: float = 0.10, long_only: tuple[str, ...] = (),
        lookbacks=(21, 63, 252), cap_gross: float = 1.5, cap_asset: float = 1.0, buffer: float = 0.2,
        cost_mult: float = 1.0, swap_mult: float = 1.0, start: str | None = None, end: str | None = None) -> pd.Series:
    p = px[assets].loc[start:end] if start else px[assets].loc[:end]
    p = p.dropna(how="all")
    ret = p.pct_change(fill_method=None).fillna(0.0)
    lr = np.log(p).diff()
    vol = lr.rolling(60, min_periods=40).std() * math.sqrt(260)
    sig = sum(np.sign(p / p.shift(n) - 1) for n in lookbacks) / len(lookbacks)
    for a in long_only:
        if a in sig: sig[a] = sig[a].clip(lower=0)
    n_live = p.notna().sum(axis=1).clip(lower=1)
    tgt = (sig * (tv / np.sqrt(n_live)).to_numpy()[:, None] / vol).clip(-cap_asset, cap_asset)
    g = tgt.abs().sum(axis=1)
    tgt = tgt.mul(np.minimum(1.0, cap_gross / g.replace(0, np.nan)).fillna(1.0), axis=0).fillna(0.0)
    # buffer
    w = np.zeros(len(assets)); W = np.zeros_like(tgt.to_numpy())
    T = tgt.to_numpy()
    for i in range(len(T)):
        move = np.abs(T[i] - w) > buffer * np.maximum(np.abs(T[i]), np.abs(w))
        w = np.where(move, T[i], w); W[i] = w
    W = pd.DataFrame(W, index=tgt.index, columns=assets)
    L, S = swap_frame(px)
    days = p.index.to_series().diff().dt.days.fillna(1).to_numpy()[:, None]
    held = W.shift(1).fillna(0.0)
    swap = (held.clip(lower=0) * L[assets].reindex(p.index) + (-held).clip(lower=0) * S[assets].reindex(p.index)) * days / 365
    half = pd.Series({a: HALF[a] / 1e4 for a in assets})
    cost = W.diff().abs().fillna(W.abs()) * half * cost_mult
    pnl = (held * ret).sum(axis=1) - swap.sum(axis=1) * swap_mult - cost.sum(axis=1)
    eq = 1 + pnl.cumsum()                                 # fixed capital, like the bot's strategies
    eq.index = pd.DatetimeIndex(eq.index)
    run.weights = W
    return eq.asfreq("D").ffill()


def show(name: str, eq: pd.Series) -> None:
    s = c.stats(eq)
    print(f"{name:52s} {s['cagr%']:6.2f}%/yr  worst drop {s['maxdd%']:5.1f}%  sharpe {s['sharpe']:5.2f}  worst yr {s['worst_yr%']:6.1f}%")


def main() -> None:
    a = argparse.ArgumentParser(); a.add_argument("--h10", required=True); a.add_argument("--wti", required=True)
    o = a.parse_args()
    px = load(o.h10, o.wti)
    fx = ["EURUSD", "GBPUSD", "AUDUSD", "USDJPY"]
    for per, s, e in (("2011-06..2018-06", "2010-06-01", "2018-06-15"), ("2020-09..2026-12", "2019-09-01", "2026-12-12")):
        print(f"--- {per} (first year is warm-up, stats from the period start)")
        k = pd.Timestamp(s) + pd.Timedelta(days=366)
        for name, assets, lo in (("FX only (4 pairs)", fx, ()), ("gold only, long/short", ["XAUUSD"], ()),
                                 ("gold only, long/flat", ["XAUUSD"], ("XAUUSD",)),
                                 ("silver only", ["XAGUSD"], ()), ("oil only", ["WTI"], ()),
                                 ("FX + gold", fx + ["XAUUSD"], ()), ("FX + gold + oil", fx + ["XAUUSD", "WTI"], ()),
                                 ("FX + gold + silver + oil", fx + ["XAUUSD", "XAGUSD", "WTI"], ()),
                                 ("gold + oil", ["XAUUSD", "WTI"], ())):
            if any(px[x].loc[s:e].notna().sum() < 300 for x in assets):
                continue
            eq = run(px, assets, long_only=lo, start=s, end=e)
            show(name, eq.loc[k:] - eq.loc[k:].iloc[0] + 1)
    print("--- long history without metals (2004-2026)")
    for name, assets in (("FX only", fx), ("oil only", ["WTI"]), ("FX + oil", fx + ["WTI"])):
        eq = run(px, assets, start="2003-01-01", end="2026-12-12").loc["2004-01-01":]
        show(name, eq - eq.iloc[0] + 1)


if __name__ == "__main__":
    main()
