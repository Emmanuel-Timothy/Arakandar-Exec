# Forex and metals strategy research (2026-12-18)

Research only. Nothing here changes the bot's order path, risk gate or live config.

Question: is there a forex or gold/silver strategy that pays better than the FX trend of PR #14
(about 0.9%/yr before swaps), after realistic spreads and swaps, inside the 1.5x leverage cap?

## Data (what the cloud can reach)

| Data | Source | Span |
|---|---|---|
| Gold, silver, EURUSD, GBPUSD, AUDUSD, USDJPY ticks with bid/ask | github.com/FX-Data/FX-Data-&lt;SYM&gt;-DS (one git branch per year; metals and USDJPY are stored /100) | 2011-05 .. 2018-06 |
| Gold token PAXG/USDT, 5-minute | data-api.binance.vision | 2020-08 .. 2026-12 |
| Gold monthly average (LBMA) | raw.githubusercontent.com/datasets/gold-prices | 1833 .. 2026-11 |
| WTI and Brent daily | raw.githubusercontent.com/datasets/oil-prices | 1986 .. 2026-12 |
| FX daily (Fed H.10) | project files data/fred/h10_daily.csv | 1971 .. 2026-12 |
| Policy rates | project files data/rates/central_bank_decisions.csv (+ ECB 2008-15 filled in common.py) | 2008 .. 2026 |

No silver after 2018-06, no intraday FX after 2018-06, nothing for 2018-07 .. 2020-08. The MT5 demo
export (`mt5_export.py`, run on the Windows laptop) fills those gaps and gives the broker's real swaps.

Rebuild the minute bars: clone a branch (`git clone --depth 1 -b XAUUSD-2015 https://github.com/FX-Data/FX-Data-XAUUSD-DS`),
resample `*_ticks.csv` (time, bid, ask, ...) to 1-minute mid OHLC + spread, save as
`$METALS_DATA/<SYM>_<YEAR>_1m.parquet`. PAXG: `research/intraday/dl.py` with symbol PAXGUSDT.

## Cost model

- Spreads: measured from the ticks (median full spread: gold 2.3 bp, silver 17 bp, EURUSD 0.3 bp,
  USDJPY 0.4 bp, GBPUSD 0.8 bp, AUDUSD 1 bp). PAXG window assumes 3 bp. Daily tests use half-spreads
  FX 1.5 bp, gold 1.5 bp, silver 9 bp, oil 4 bp. Stops pay one extra half-spread.
- Swaps, per 21:00 UTC roll (Wednesday x3): policy-rate differential plus broker markup on both
  sides (FX 1%/yr, metals 2.5%/yr, oil 3%/yr). Long gold today costs about 3.8% + 2.5% = 6.3%/yr.

## Results

Returns are per year on fixed starting capital; "drop" is the worst fall from a peak.

| Strategy | Window | Return/yr | Worst drop | Verdict |
|---|---|---|---|---|
| FX daily trend (PR #14 rule), 4 pairs, with swaps | 2004-2026 | -1.9% | 40% | swaps + spreads eat the 0.4% gross |
| Gold daily trend, long/flat | 2012-2018 | -3.9% | 23% | loses in a falling/choppy market |
| Gold daily trend, long/flat | 2021-2026 | +6.7% | 10% | works in the gold bull market |
| Gold monthly 10-month trend, long/flat | 1976-2026 | +4.2% | 60% | 50-year check; 1980-2000 was a long losing stretch |
| Gold monthly 10-month trend, long/flat | 2000-2026 | +6.2% | 30% | |
| Silver daily trend | 2012-2018 | -5.1% | 43% | 17 bp spreads |
| Oil daily trend | 2004-2026 | +0.9% | 21% | too small |
| FX + gold + oil trend portfolio | 2021-2026 | 0.0% | 16% | FX drags gold down |
| Hourly breakout (crypto survivor, unchanged), gold, 0.25% risk/trade | 2011-2018 | +1.7% | 8% | small but positive |
| same | 2020-2026 | +0.9% | 9% | |
| same, 4 FX pairs | 2011-2018 | -3.1% | 24% | loses |
| Night mean reversion (23-06 UTC), EURUSD only, 1x | 2015-2018 | +4% | | only 1 of 4 pairs works; others and gold lose -> chance |
| Gold dip-buying in uptrend (RSI-2) | both | about 0% | 8-12% | nothing |

Crypto trend + gold trend (2021-09 .. 2026-12): daily correlation 0.06. 50/50 split: 8.9%/yr,
worst drop 17%, versus crypto alone 10.9%/yr, worst drop 32%.

## Verdict

No forex strategy tested pays after costs. Gold is the only market with an edge, and only for a
slow long/flat trend; its profits come from gold bull markets. Its best use is as a small
diversifier next to the crypto trend, which the existing TrendVolTarget (long_only) can already
run. Before any paper run: export the broker's real swap rates and 2018-2026 data with
`mt5_export.py`, and recheck.

## Scripts

- `common.py` loaders, rates, swap model, stats
- `gold_monthly.py` 1976-2026 monthly gold trend
- `daily_trend.py` FX/gold/silver/oil daily trend portfolio
- `breakout.py` hourly channel breakout (gold, silver, FX)
- `asian_fade.py` quiet-hours mean reversion with real spreads
- `mt5_export.py` read-only MT5 demo export of bars + symbol specs (tests: tests/test_mt5_export.py)
