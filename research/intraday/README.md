# Intraday crypto research (2026-12-12)

Research only; nothing here is wired into the live bot.

1. `python dl.py BTCUSDT ETHUSDT SOLUSDT BNBUSDT XRPUSDT` downloads 5m klines 2020-01..2026-12 from data-api.binance.vision into `$INTRADAY_DATA` (default `data/intraday/`).
2. `python grid.py` runs 1,044 configs over 6 strategy families (channel breakout, mean reversion, RSI-2, short-term momentum, opening-range breakout, volatility breakout) on all 5 coins; `python analyze.py` prints the dev (2020-22) vs holdout (2023-26) table.
3. `python deep2.py` is the mark-to-market deep dive of the one survivor (1h 96-bar channel breakout, 3 ATR stop) against the daily trend ensemble.

Costs: Binance USD-M futures taker 0.05%/side, slippage 2bp (BTC/ETH) or 4bp (others) per side, doubled on stop fills, funding 0.01%/8h charged on every position. Sizing: risk a fixed % of equity per trade from the stop distance, capped per trade and in total. Intrabar order is pessimistic (stop before target).
