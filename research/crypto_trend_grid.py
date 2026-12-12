"""Crypto trend design grid (research only, needs pandas): the vectorized study behind TrendEnsemble.

  python research/crypto_trend_grid.py --config config/fluyt.crypto-backtest.yaml

Reads the 1d kline cache for BTC and ETH and runs every combination of three rule families
(momentum, price vs moving average, breakout) x four lookback sets x two vol windows, long/flat,
vol-targeted (0.5 annual for the book, each coin <= 50% of capital), 15 bp per side (fee + slippage),
on the development window (2018-06 .. 2022-12) and the holdout (2023 on). The point is the SPREAD
of results, not the best cell: TrendEnsemble averages all three families over 20/50/100/200 days
instead of picking one. Weights are decided at a close and earn the next day's return; no
compounding effects on sizing beyond the daily rebalanced weight. The engine report
(research/crypto_trend_report.py) is the authoritative backtest.

Result (run 2026-12-12): all 24 cells positive in both windows; development Sharpe 0.97..1.42,
holdout 0.38..0.97; buy-and-hold 50/50 BTC/ETH 0.66 and 0.59 (max drawdown 76% and 68%).
"""
from __future__ import annotations

import argparse
import itertools
import math
from datetime import date

import pandas as pd

from fluyt.backtest.data import load_bars
from fluyt.config import load_config

LOOKBACKS = {"5-40": [5, 10, 20, 40], "10-160": [10, 20, 40, 80, 160], "20-200": [20, 50, 100, 200],
             "50-365": [50, 100, 200, 365]}


def sig_momentum(c: pd.DataFrame, lbs: list[int]) -> pd.DataFrame:
    return sum(((c / c.shift(n) - 1).apply(lambda s: s.map(lambda v: (v > 0) - (v < 0), na_action="ignore"))
                for n in lbs)) / len(lbs)


def sig_sma(c: pd.DataFrame, lbs: list[int]) -> pd.DataFrame:
    return sum(((c - c.rolling(n).mean()).apply(lambda s: s.map(lambda v: (v > 0) - (v < 0), na_action="ignore"))
                for n in lbs)) / len(lbs)


def sig_breakout(c: pd.DataFrame, lbs: list[int]) -> pd.DataFrame:
    out = []
    for n in lbs:
        st = pd.DataFrame(float("nan"), index=c.index, columns=c.columns)
        st[c >= c.rolling(n).max()] = 1.0
        st[c <= c.rolling(max(2, n // 2)).min()] = 0.0
        out.append(st.ffill().fillna(0.0))
    return sum(out) / len(lbs)


def run(c: pd.DataFrame, sig: pd.DataFrame, vol_win: int, tv: float = 0.5, cost: float = 0.0015) -> pd.Series:
    vol = c.apply(lambda s: s.map(math.log)).diff().rolling(vol_win).std() * math.sqrt(365)
    w = (sig.clip(lower=0) * tv / math.sqrt(c.shape[1]) / vol).clip(upper=1 / c.shape[1]).fillna(0.0)
    return (w.shift(1) * c.pct_change()).sum(axis=1) - w.diff().abs().sum(axis=1) * cost


def sharpe_dd(pr: pd.Series) -> tuple[float, float]:
    eq = (1 + pr).cumprod()
    return round(pr.mean() / pr.std() * math.sqrt(365), 2), round(float((1 - eq / eq.cummax()).max()) * 100, 1)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/fluyt.crypto-backtest.yaml")
    a = ap.parse_args()
    app = load_config(a.config)
    bars = load_bars(app, ["BTCUSD", "ETHUSD"], "1d", date(2017, 8, 17), date(2026, 12, 11)).bars
    c = pd.DataFrame({s: pd.Series({pd.Timestamp(b.start_ts, unit="s"): float(b.close) for b in bs})
                      for s, bs in bars.items()})
    fams = {"momentum": sig_momentum, "sma": sig_sma, "breakout": sig_breakout}
    print(f"{'family':9} {'lookbacks':9} {'volwin':6}  dev_sharpe dev_dd  holdout_sharpe holdout_dd")
    for (fn, f), (ln, lbs), vw in itertools.product(fams.items(), LOOKBACKS.items(), (20, 60)):
        pr = run(c, f(c, lbs), vw)
        d, h = sharpe_dd(pr.loc["2018-06-01":"2022-12-31"]), sharpe_dd(pr.loc["2023-01-01":])
        print(f"{fn:9} {ln:9} {vw:6}  {d[0]:10} {d[1]:6}  {h[0]:14} {h[1]:10}")
    bh = c.pct_change().mean(axis=1)
    print("buy&hold 50/50", sharpe_dd(bh.loc["2018-06-01":"2022-12-31"]), sharpe_dd(bh.loc["2023-01-01":]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
