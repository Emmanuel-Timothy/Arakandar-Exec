# EA Miracle88, Fibonacci, turning points, range trading (2026-12-24)

Research only; nothing here touches the order path, risk gate or live config. Results: project files
`backtests/fx_ea_fib_reversal/report.md`.

1. `mkdir -p /tmp/fxd/out; python fetch_ticks.py EURUSD-2019` (one FX-Data year per call; 1-4 GB RAM each, so at most 2 at once)
2. `python ea_report.py EURUSD 2010-2013 21 15 full`, then `python ea_report.py merge` (EA simulation; `ea_sim.py` lists the rules)
3. `python fib_turn_range.py EURUSD` (entries vs random), `python range_daily.py` (Fed daily to 2026), `python swing_check.py` (robustness)
4. `python combo_report.py out.json` (every switch combination of the bot's RangeCombo), `python combo_hourly.py` (same on hourly prices)
5. `python switcher.py out.json` (condition switcher: one strategy per market condition; project files `backtests/fx_switcher/report.md`)
6. `python chart.py ea_accounts.csv.gz out.png`

Tests: `python -m pytest research/fx_ideas`. Needs numba, pandas, pyarrow, matplotlib (not bot dependencies). The EA source is not committed.
