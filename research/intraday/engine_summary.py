"""Summarize engine backtests (python -m fluyt.backtest run ... --out DIR) on fixed capital:
profit/yr and worst drop as % of the 10k capital, per period and per year."""
import sys
import pandas as pd

CAP = 10_000.0
PERIODS = {"2020-22 (picked on)": ("2020-01-01", "2023-01-01"), "2023-26 (test)": ("2023-01-01", "2026-12-11"),
           "2025-26": ("2025-01-01", "2026-12-11")}
for d in sys.argv[1:]:
    e = pd.read_csv(f"{d}/equity.csv", parse_dates=["time"]).set_index("time").equity
    e = e.groupby(e.index.floor("D")).last()
    print(f"== {d}")
    for nm, (a, b) in PERIODS.items():
        x = e[a:b]
        x0 = e[:a].iloc[-1] if len(e[:a]) else CAP
        pnl = x - x0
        days = len(x)
        dd = (pnl - pnl.cummax()).min()
        r = x.diff().fillna(x.iloc[0] - x0) / CAP
        print(f"  {nm:20s} profit/yr {pnl.iloc[-1] / CAP / days * 365 * 100:6.1f}%  avg/day {r.mean() * 100:.3f}%  "
              f"worst drop {dd / CAP * 100:5.1f}% of capital  sharpe {r.mean() / r.std() * 365 ** .5:.2f}  "
              f"worst month {(e.resample('ME').last().diff()[a:b].min()) / CAP * 100:.1f}%")
    y = e.resample("YE").last()
    print("  per year % of capital:", ((y.diff().fillna(y.iloc[0] - CAP)) / CAP * 100).round(1).tolist())
