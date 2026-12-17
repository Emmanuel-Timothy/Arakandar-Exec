# Running the bot on a 100x account without risking a wipe-out

**In short:** no trading rule makes 100x of *real* exposure safe. What we can do is let the bot run on an account that *allows* 100x while it never *uses* more than 1.5x. It also sizes every trade so that hitting the stop costs about 0.5% of the account. In the backtests, the guarded bot never came close to the broker's stop-out. That held in 2008, 2010, 2014-15 and 2022, and for every one of 252 fresh 3-year accounts. The 100x setup died in all of them, and the "990 pips" (~11x) setup died in 1 out of 5. The guards make the bot safe, but they do not make it profitable: long-run returns stay small (about 0.5 to 1% a year on EUR/USD), and on EUR/GBP the strategy loses money either way. The guards only make the losses small and slow.

## What changed in the bot (PR, not live yet)
1. **Effective-leverage cap in the risk gate.** Before every new trade, the risk gate adds up all open positions, pending orders and the new order, and divides by the account's equity. If the result is above 1.5x, it rejects the order. The broker's 100x doesn't come into it. Closing trades are never blocked.
   - "Equity" means the starting capital you set plus profit and loss. If the broker reports a lower balance, the gate uses that. A bigger broker balance never raises the limit.
2. **Size by risk, with a stop.** A new option for the FX trend strategy. The stop sits 3 daily price swings (standard deviations) away, and the position is sized so that hitting the stop loses 0.5% of capital. The stop follows the price up (or down, for a short) and never moves back. After a stop, the bot doesn't re-enter in the same direction for 20 days, unless the trend flips.
3. **Margin-level alarm.** The bot reads equity and margin level from MT5 and OANDA every 30 seconds. Below a 1,000% margin level it opens nothing new. Below 500% it sends a CRITICAL Telegram alert. Brokers stop you out at 20 to 50%. At 1.5x on a 100x account, the margin level sits around 6,700%.

## Why the account can't be wiped out this way
At 1.5x, EUR/USD would have to move about 67% against you in one go to wipe the account. Its worst day since 2003 was 4.7%. Its biggest crisis move, peak to bottom, was 32% (2014-15), and that took ten months, during which the stops had long since closed the trade. At 100x, a 1% move is the whole account, and that happens about 10 times a year.

## Results: EUR/USD, one account from 2003 to Dec 2026
| Setup | What happened | Worst drop from a high | Worst single day | Return per year | Most leverage used |
|---|---|---|---|---|---|
| 100x | Stopped out Feb 2003, after 7 weeks | 77% | −64% | n/a | 100x |
| ~11x ("990 pips") | Wiped out Dec 16 2008 | 100% | −100% | wiped out | 11x |
| 1.5x always, no stop | Survived | 43% | −7.9% | +1.7% | 1.5x |
| **Guarded, 0.5% risk per trade** | **Survived** | **8.5%** | **−0.75%** | +0.5% | 0.74x |
| Guarded, 1% risk per trade | Survived | 16% | −1.5% | +1.0% | 1.47x |

## A fresh account started every month from 2003 to 2023, each run for 3 years (252 accounts)
| Setup | Wiped out | Typical money left | Worst account | Worst drop | Ended in profit |
|---|---|---|---|---|---|
| 100x | **100%** (75% within 30 days) | 22% | 0% | 100% | 10% |
| ~11x ("990 pips") | **19%** | 36% | 0% | 100% | 21% |
| 1.5x always, no stop | 0% | 106% | 66% | 39% | 60% |
| **Guarded, 0.5% risk** | **0%** | 102% | **93%** | **8.5%** | 77% |
| Guarded, 1% risk | 0% | 104% | 87% | 16% | 77% |

## The crisis periods: a fresh account opened at the start of each one (EUR/USD)
| Crisis | 100x | ~11x | Guarded 0.5% | Guarded 1% |
|---|---|---|---|---|
| 2008 (from Jul 15) | stopped out in 1 week, −74% | **wiped out Dec 16** | +0.2% (worst drop 1.8%) | +0.3% (3.5%) |
| 2010 euro debt (from Dec 1 2009) | wiped out in 3 days | +111% (worst drop 43%) | +0.6% (1.1%) | +1.2% (2.2%) |
| 2014-15 ECB money printing (from May 6 2014) | wiped out in 3 days | +566% (worst drop 28%) | +6.1% (1.3%) | +12.3% (2.4%) |
| 2022 energy shock (from Feb 10) | stopped out Mar 30 | +351% (worst drop 33%) | +3.1% (0.9%) | +6.2% (1.7%) |

The 11x numbers look tempting in three of these periods. That's the trap: leverage multiplies wins too, but one bad period ends the account for good, and 2008 did exactly that.

## The real bot on the 5-pair FX portfolio (EUR/USD, GBP/USD, AUD/USD, USD/JPY, AUD/JPY), 2002 to 2026
This run goes through the actual code: strategy, executor, risk gate with the new cap, and a simulated broker.

| Setup | Return per year | Sharpe | Worst drop | Worst day | Typical / max leverage | Lowest margin level at 100x |
|---|---|---|---|---|---|---|
| FX trend as merged (PR #14) | +0.94% | 0.15 | 26% | −3.7% | 1.25x / **3.6x** | 2,788% |
| + 1.5x cap only | −0.05% | 0.04 | 29% | −4.0% | 1.14x / 1.55x | 6,456% |
| **0.5% risk + stop + 1.5x cap** | +0.73% | **0.20** | **15%** | −2.4% | 0.57x / 1.5x | 6,670% |
| 1% risk + stop + 1.5x cap | +0.02% | 0.04 | 32% | −4.6% | 0.97x / 1.54x | 6,509% |

- **The FX trend strategy as merged already goes above 1.5x:** up to 3.6x, and above 2.9x on 1% of days. Adding the cap on its own makes results worse, because the cap keeps cutting the strategy's orders in half. Sizing by risk fixes that: the trades are smaller to begin with, so the cap rarely has to step in.
- **0.5% risk per trade is the best setting:** worst drop 15% instead of 26%, and a better return for the risk taken (Sharpe 0.20 vs 0.15). At 1% risk the cap blocks too many orders.
- Leverage can drift slightly above 1.5x (1.55x) after losses. That's on purpose: the gate blocks new trades but never forces a sale. Stops and exits bring it back down.

## What this test does not show
- **Daily closing prices only.** Stops are checked on the day's close, so a fast day costs the whole day's move. That's included above (the worst day is shown). A real broker stop, sitting on the broker's server, would trigger earlier. It's not built yet (follow-up).
- **Overnight financing (swap) is not included.** At 0.5x average leverage it costs or pays about 1% of the account a year, not 20 to 35% as at 11x.
- Weekend gaps and flash crashes (Swiss franc 2015, pound 2016) can be bigger than any daily close shows. At 1.5x, even a 20% gap costs about 30% of the account. At 11x it's the whole account and more.
- The returns are small. The guards make losses small and slow; they don't add an edge the strategy doesn't have.

Data: Fed H.10 daily noon rates. Script: `research/leverage/safe_leverage_report.py`. Numbers: `report.json` and the equity CSVs in this folder.
