# 100x leverage by lot size on a $60 account (EUR/USD and gold), Dec 2026

Research only. No orders were placed and the bot's risk gate and order path were not changed.

**Short version:** on a standard 1:100 account with about $60 (Rp1,000,000), even the smallest lot is heavy. 0.01 lot of EUR/USD is already about **18x** leverage, and 0.01 lot of gold is about **61x**, because gold is now near $3,636 an ounce. You can't even open 0.1 lot EUR/USD or 0.02 lot gold: the broker would ask for more margin than you have. Holding any of these for a year without a stop loss wipes the account more often than not, and with no proven edge the expected return is negative (spread and swap). If you want to try 100x, use **0.01 lot EUR/USD only, with a hard stop loss and short holds**. The safe way to trade with $60 is a **cent account**, where 0.01 lot is about 100 times smaller.

## Setup
- Account: $60, leverage 1:100 (margin = position value / 100). Margin call at 100% margin level, stop-out at 50% (common in Indonesian-licensed brokers; check yours).
- Prices: Binance EURUSDT and PAXGUSDT hourly closes (EUR/USD and gold proxies, 2020 to Dec 19 2026). Weekend hours dropped, so Monday opens as a gap like the real market. Short 1-2 hour glitches in the crypto pairs removed. Long-history check: Fed H.10 EUR/USD daily closes 2003-2026 gave the same picture.
- Costs: spread 1.2 pips EUR/USD, $0.30 gold. Swap from Fed 4.00% / ECB 2.50% plus broker markup: long EUR/USD costs ~2.5%/yr of position value, short earns ~0.5%; long gold costs ~6.5%/yr, short gold ~-1.5%.
- Test: open the lot at every day's start since 2020, both buy and sell, hold for a week, a month or a year, no stop loss, and see how often the broker stops you out. This is "a trader with no edge", the honest baseline until a strategy shows real edge.

## What each lot size means today (EUR/USD 1.0677, gold $3,636)
| Lot | Position | Margin used | Effective leverage | Per pip / $1 | Margin call after | Stop-out after |
|---|---|---|---|---|---|---|
| EUR/USD 0.01 | $1,068 | $10.68 | 18x | $0.10/pip | 492 pips (4.6%) | 545 pips (5.1%) |
| EUR/USD 0.02 | $2,135 | $21.35 | 36x | $0.20/pip | 192 pips (1.8%) | 245 pips (2.3%) |
| EUR/USD 0.03 | $3,203 | $32.03 | 53x | $0.30/pip | 92 pips (0.9%) | 145 pips (1.4%) |
| EUR/USD 0.04 | $4,271 | $42.71 | 71x | $0.40/pip | 42 pips (0.4%) | 95 pips (0.9%) |
| EUR/USD 0.05 | $5,339 | $53.39 | 89x | $0.50/pip | 12 pips (0.1%) | 65 pips (0.6%) |
| EUR/USD 0.1 | $10,677 | $106.77 | 178x | $1/pip | can't open | can't open |
| Gold 0.01 | $3,635 | $36.35 | 61x | $1 per $1 | $23 (0.6%) | $41.50 (1.1%) |
| Gold 0.02+ | $7,270+ | $72.70+ | 121x+ | | can't open | can't open |

For scale: in 2026 gold's typical day ranged $57 from high to low, and two days in three ranged more than the $41 that stops out 0.01 lot. EUR/USD's typical 2026 day ranged 36 pips, and about one day in six ranged more than the 65 pips that stops out 0.05 lot.

## How often the account gets stopped out (buy and sell averaged, no stop loss)
| Lot | 1 week | 1 month | 1 year | Typical (median) result after 1 year |
|---|---|---|---|---|
| EUR/USD 0.01 | 0.1% | 3% | 54% | -91% |
| EUR/USD 0.02 | 4% | 30% | 79% | -83% |
| EUR/USD 0.03 | 16% | 51% | 87% | -75% |
| EUR/USD 0.04 | 33% | 65% | 91% | -66% |
| EUR/USD 0.05 | 48% | 73% | 94% | -58% |
| Gold 0.01 | 27% | 55% | 87% | -86% |

Fed daily data 2003-2026 (includes 2008): EUR/USD 0.01 stop-out 0.4% / 7% / 59%, 0.02 8% / 34% / 79%, 0.05 48% / 72% / 92%.

## Expected return
- With no edge, buy and sell average out to roughly zero price gain, so you keep the costs: spread on every trade and swap every night. Long EUR/USD 0.01 pays about $27 a year in swap, 44% of the account. **Long gold 0.01 pays about $236 a year in swap, four times the account**: even if gold stayed flat, swap alone would stop you out in about two months.
- Averages look better than they are. Gold rose 84% since 2020, so a few lucky long-gold runs multiplied the account and pull the average up (+278% average for a 1-year long), but 75% of those same runs were stopped out first and the typical run lost 86%. Short gold was stopped out 99% of the time over a year.
- At higher lots the average is near zero but the typical result is a big loss: most runs die, a few win big. That is a lottery ticket, not a strategy.

## Recommendation
1. **Best:** open a cent account (most Indonesian-facing MT5 brokers offer one; check). There 0.01 lot EUR/USD is about $11 of position, so 0.01-0.08 lots keeps you at the bot's 1.5x limit, and the bot's existing risk settings apply.
2. **If you stay on a standard account:** 0.01 lot EUR/USD only, always with a stop loss of about 30 pips (a $3 loss, 5% of the account) placed with the order, and avoid holding long EUR/USD for weeks because of the swap. Never more than 0.01 lot.
3. **Avoid:** gold on a standard account at $60 (0.01 lot is 61x), and any lot of 0.02 or more on EUR/USD.

Script: research/leverage/lot_size_sim.py (branch claude/project-thread-2q22hn). Data: report.json in this folder.
