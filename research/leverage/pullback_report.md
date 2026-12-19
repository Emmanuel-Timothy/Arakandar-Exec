# Short-range pullback bot at 100x on a $60 account (EUR/USD and gold), Dec 2026

Research only. No orders were placed and the bot's risk gate and order path were not changed.

**Short version:** a bot that buys dips in an uptrend (and sells rallies in a downtrend) on 15-minute charts, holds a few hours, uses a stop loss and is always flat by the end of the day does **no better than random entries**. I tested 432 versions on each market. On EUR/USD none was profitable in both the 2020-22 and the 2023-26 periods. On gold none was profitable in either period. Before costs the entries break even, about as good as a coin flip. After the spread they lose 1-3 basis points per trade, and with 150-400 trades a year that adds up. The stop loss does make the account last longer than holding with no stop, but it doesn't make the bot profitable.

## What was tested
- Trend: price above (below) its 25h / 50h / 100h moving average (EMA 100/200/400 on 15m), and the average rising (falling).
- Pullback: RSI(14) dipped under 30 or 40 (over 70 / 60 for shorts) in the last 2 hours, or price fell under the 20-bar average. Entry when the bar closes back across the 20-bar average (the bounce).
- Exit: stop 1 / 1.5 / 2 / 3 x ATR, target 1 / 1.5 / 2 / 3 x the stop, max hold 2 / 4 / 8 hours, always closed by 20:45 UTC (03:45 Jakarta). So there is no overnight holding and no swap. Entries only 07:00-19:00 UTC (London and New York hours).
- Costs: spread 1.2 pips EUR/USD, $0.30 gold, plus slippage on stops (0.2 pip, $0.10). Stops are filled at the next 15-minute close, so gaps past the stop are paid.
- Prices: Binance EURUSDT and PAXGUSDT 15-minute bars (stand-ins for EUR/USD and gold), weekends removed, exchange glitches filtered using past data only. Parameters were picked on 2020-22 and judged on 2023-26 (data the picking never saw).
- Control: random entry times and directions with the same stops, targets and end-of-day close.

## Results
| | EUR/USD | Gold |
|---|---|---|
| Versions profitable 2020-22 | 4 of 432 | 0 of 432 |
| Versions profitable 2023-26 | 3 of 432 | 0 of 432 |
| Profitable in both | 0 | 0 |
| Best 2020-22 version, 2023-26 | -0.05R a trade, 48% wins, 164 trades/yr | -0.09R a trade, 46% wins, 409 trades/yr |
| Same, before spread | +0.27 bp a trade (noise) | -1.9 bp a trade |
| Random entries, same exits | -0.07R, before spread +0.2 bp | -0.04R, before spread -0.6 bp |

(R = the amount risked on a trade. -0.05R means losing 5% of the risk on average every trade.)

## Risk on the $60 account (best version, 2023-26, fixed lot)
"Ruined" = equity falls below the margin needed to open the lot, or the broker's 50% stop-out hits inside a trade.

| Lot | Typical loss if stopped | Bad-case stop (90th pct) | Ruined in 1 week / 1 month / 1 year | Typical result after 1 year |
|---|---|---|---|---|
| EUR/USD 0.01 | $1.71 (3% of account) | $3.15 | 0% / 0% / 0% | -21% |
| EUR/USD 0.02 | $3.41 (6%) | $6.31 | 0% / 0% / 51% | -61% |
| EUR/USD 0.03 | $5.12 (9%) | $9.46 | 1% / 16% / 82% | -47% (ruined) |
| EUR/USD 0.05 | $8.54 (14%) | $15.77 | 48% / 80% / 100% | ruined |
| Gold 0.01 | $10.49 (17%) | $26.24 | 32% / 76% / 100% | ruined |

Compared with holding and no stop (earlier test): EUR/USD 0.01 went from 54% wiped in a year to 0%, but it still bleeds about a fifth of the account a year. Gold 0.01 is still wiped within a year, because one stop costs about a sixth of the account.

## What this means
- Retracement entries are a sensible idea, but on these markets at 15 minutes to a few hours the price moves are close to random. The spread is a fixed toll on every trade, so trading more often loses faster.
- This matches the earlier crypto intraday study (1,044 setups, all lost after costs) and the forex studies. Only slower trend systems (days to weeks) have shown an edge.
- If you still want the bot to trade short-range at 100x: EUR/USD 0.01 lot only, stop on every order. It won't blow up, but expect to lose roughly $1 a month for the experience. 0.02 lot and up, and any gold lot, aren't safe at $60.

## Caveats
Proxy prices from a crypto exchange, not your broker's feed. 15-minute granularity. 2020-2026 only. A check on your broker's own data (MT5 export from your demo, research/metals/mt5_export.py) would confirm. Given how far from an edge every version is, I don't expect the answer to change.

Script: research/leverage/pullback_sim.py (branch claude/project-thread-2q22hn). Full grid: EURUSD_grid.csv, XAUUSD_grid.csv in this folder.
