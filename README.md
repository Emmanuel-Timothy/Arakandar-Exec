# Arakandar-Exec
Current State: ARAKANDAR Exec 1: Fluyt

## Running Fluyt (`python -m fluyt`)

One process runs everything: feeds, risk gate, monitoring, broker adapter and the single executor.
Paper is the default. There is no strategy yet; the only order source is the clearly labelled
manual test order, which goes through the executor queue like any other order.

```bash
pip install -e '.[dev]'
cp config/fluyt.example.yaml config/fluyt.yaml        # then edit; no secrets in this file
python -m fluyt check                                 # config + env check, no network
python -m fluyt run                                   # sim broker: simulated fills at live prices
python -m fluyt run --broker binance                  # Binance SPOT TESTNET (paper config)
python -m fluyt run --broker binance --test-order BTCUSD:buy:0.0001 --round-trip --exit-after-test
python -m fluyt kill "reason"                         # from another terminal: halt all trading
python -m fluyt reduce-only "reason"                  # exits only, no new entries (--off to lift)
python -m fluyt run --reduce-only                     # start in reduce-only mode
python -m fluyt news                                  # this week's economic events and what each blocks
```

Forex/metals on OANDA: see [Forex and metals on OANDA](#forex-and-metals-on-oanda-fluytbrokersoanda-fluytfeedsoandapy).
Forex, gold, oil, indices and stock CFDs on one MetaTrader 5 account: see the MetaTrader 5 section below.

Environment variables (never put these in the config file; they are never logged):

| Variable | When |
|---|---|
| `BINANCE_TESTNET_API_KEY`, `BINANCE_TESTNET_API_SECRET` | `--broker binance` with a paper config (keys from testnet.binance.vision) |
| `BINANCE_API_KEY`, `BINANCE_API_SECRET` | live only |
| `FLUYT_TELEGRAM_BOT_TOKEN`, `FLUYT_TELEGRAM_CHAT_ID` | when `monitoring.sinks` includes `telegram` (remove it to run without) |
| `FLUYT_CONFIG` | optional config path (default `config/fluyt.yaml`, or `--config`) |
| `FLUYT_MODE=paper` | optional: forces paper whatever the file says |
| `FLUYT_LOG_LEVEL` | optional, default `INFO` |
| `FLUYT_HEARTBEAT_URL` | optional (required with `monitoring.heartbeat_required: true`): dead-man ping URL, e.g. a healthchecks.io check |

Brokers: `--broker sim` (default) fills in-process at the feed price, so nothing leaves the
machine. `--broker binance` talks to the Binance testnet unless the config is live.

Safety rails in the entry point:
- Refuses to start without `risk.kill_switch_file`, so `python -m fluyt kill` (or `touch` on that
  file) always reaches a running process. The executor polls it every `executor.kill_poll_s`,
  rejects every new order and calls `cancel_all`. Delete the file and restart to resume.
- A live config (`mode: live` + `live_confirmed: true`) also needs `--broker binance --confirm-live`.
- Manual test orders: refused in live mode; LIMIT IOC at mark +/- `--slippage-pct` (default 0.5,
  max 2); notional capped by `--max-notional` (default 25 base currency) on top of every risk-gate
  limit; sent only once a fresh price is in the book (`--price-timeout`, default 30s).
  `--round-trip` sells back what was bought. Binance rejects orders below its minimum notional (a few USDT); that reject is clean (nothing placed).
- Ctrl-C / SIGTERM: stop accepting orders, finish the one in flight, `cancel_all` at the broker,
  stop feeds, flush alerts and the JSONL log (`executor.log_path`). If the executor task dies, the
  kill switch trips and the process shuts down.

Exit codes: 0 ok, 1 runtime error, 2 refused to start (config/env/safety), 3 test order not filled.

Testnet notes: the default `feeds.fx.USDT` rate comes from the `USDCUSDT` testnet book. If the
testnet doesn't list that pair, prices stay unpublished and every order is rejected as stale (fail
closed); for a testnet run you can use `USDT: {fixed_rate: 1}` instead.

### Restart safety

- **Order journal** (`executor.journal_path`, default `state/orders.jsonl`): every approved order is
  written and fsynced *before* it goes to the broker, then its fill/outcome after. On start the
  risk gate's positions and today's PnL are rebuilt from it, and no client order id is ever reused
  (Binance only rejects duplicate ids among *open* orders). The file is locked: a second Fluyt on
  the same journal is refused. Unreadable journal: refuses to start. Journal write fails: the order
  is not sent and the kill switch trips. Keep this file; deleting it resets positions to flat.
- **Crash recovery**: orders that were in flight when the process died are looked up at the broker
  (after `restart_settle_s`). Filled: applied to the gate. Not there: released. Still unknown: kill
  switch trips. The background reconciler (`reconcile_interval_s`) keeps asking about any order
  left unknown after a timeout and applies a late fill when it shows up (alert; the kill switch
  stays tripped until you reset it).
- **Position check** (Binance): at start and every `position_check_s`, the bot's positions are
  compared with the account balances. The account holding *less* than the bot believes (beyond
  `position_tolerance_pct` / `position_dust_notional`) trips the kill switch. Holding *more* is
  fine: the bot only tracks what it bought, not coins already in the account.
- **Kill switch persists**: an automatic trip also creates `risk.kill_switch_file`, so a restart
  stays halted until you delete it.
- **Daily loss limit** resets at `risk.day_rollover_utc` (default 00:00 UTC), journaled, and is not
  reset by restarting.
- **Heartbeat**: with `FLUYT_HEARTBEAT_URL` set, Fluyt pings it every `heartbeat_interval_s`
  (`/fail` if the executor died). Create a check at healthchecks.io (free) with that period, point
  its alerts at Telegram, and you hear about crashes, hangs and lost connectivity that the
  in-process Telegram alerts cannot report.

### Entry guards (risk gate)

Four checks that only ever block orders that open or grow a position. Orders that shrink one
(exits, stop-losses, flatten) always pass them, and none of them makes the gate "halted", so they
never trigger flatten-on-halt.
- **Reduce-only** (`risk.reduce_only`, `risk.reduce_only_file`): only orders that shrink a
  position pass; no new entries, no adding, no flips. `python -m fluyt reduce-only` creates the
  file and a running Fluyt obeys it on the next order; `--off` deletes it. `run --reduce-only` or
  `reduce_only: true` keep it on for the whole run. Alert while on.
- **Exit cooldown** (`cooldown_after_exit_s`, default 60): after a symbol's position closes or
  flips, no new entry in that symbol for this long.
- **Losing-streak pause** (`max_consecutive_losses` default 3, `loss_streak_pause_s` default
  3600): a round trip (flat to flat, partial exits included, fees counted) that loses money adds one
  to the streak, anything else resets it. At the limit every new entry pauses. Alert while paused.
  For both, a position worth at most `flat_dust_notional` (default 5) counts as flat, so an exit
  that leaves fee dust (Binance takes the buy fee in BTC) still closes the round trip.
- **Single-order cap**: `max_order_notional` (all symbols), tightened by
  `max_order_notional_per_class` and a symbol's own `max_order_notional`; the smallest wins.
- **Rate limits**: `max_orders_per_minute` (everything) and `max_orders_per_minute_per_strategy`
  (default 30, overrides in `strategy_max_orders_per_minute`; the risk flatten is exempt).

- **News blackout** (`news:`, `fluyt/news`): no new entry in a symbol from shortly before to
  shortly after a scheduled high-impact event that touches one of its currencies. See
  [News blackouts](#news-blackouts-fluytnews).

Cooldowns and the streak are computed from fill timestamps, so restarts rebuild them from the
journal; recent order times come back from its intent records, so a crash-and-restart loop cannot
reset the rate limits.

### Effective-leverage cap (`risk.leverage`) - safe on a 100x broker account
The broker's maximum leverage (e.g. 100x) is what it *allows*; this caps what the bot *uses*.
- A non-reducing order is rejected when gross notional of all positions + pending orders + the
  order / equity > `max_effective_leverage` (default 1.5, hard max 5). Exits always pass.
- Equity = `capital` + realized P&L since the state began (persisted) + unrealized, or the broker's
  equity when lower and fresh. MT5 and OANDA report equity + margin level (`get_account`, read by
  the reconciler every `executor.account_check_s`, 30s). `require_broker_equity: true` (live on a
  margin broker): no new entries without a fresh reading; paper `--broker sim` ignores it.
- Broker margin level below `min_margin_level_pct` (1000): no new entries; below
  `margin_alert_level_pct` (500): CRITICAL alert. Also alerts: leverage above the cap (after losses),
  no fresh broker equity. At 1.5x on a 100x account the margin level is ~6,700%.
- Strategy side: `TrendVolTarget(risk_per_trade=0.005, stop_vol_mult=3.0, reentry_bars=20)` sizes
  each trade so its trailing stop loses ~0.5% of capital. Backtests vs 100x / 11x:
  `research/leverage/safe_leverage_report.py` (report next to it).

### News blackouts (`fluyt/news`)

Fluyt does not trade the news. It steps aside from it: around scheduled high-impact releases
(FOMC, NFP, CPI, central bank decisions...) spreads widen, prices gap and stops slip, and the
direction is a coin flip for anyone not co-located with the data. In 2008-2026 Fed H.10 data,
EUR/USD and USD/JPY daily moves on central bank decision days were 1.3-1.8x a normal day, and about
a fifth of the largest 1% of daily moves fell on those ~4% of days.

- **Source**: ForexFactory's free weekly calendar JSON (`news.sources: [forexfactory]`, all G10
  currencies, impact-rated, no key). Refreshed hourly by its own asyncio task; the risk gate only
  reads the in-memory calendar, so no order ever waits on the network. The last good calendar is
  saved to `news.cache_file` and loaded at startup.
- **Your own events**: `news.files`, CSV `time_utc,currency,impact,title`. `currency` may be a
  currency (USD), a coin (BTC), an asset class (CRYPTO, FX, COMMODITY, STOCK) or ALL. Re-read on
  every refresh; a malformed file refuses startup. Backtests use these files (no network).
- **Matching**: an event touches a symbol when its currency is the instrument's base asset or
  quote currency (USDT counts as USD via `currency_aliases`, so US CPI pauses BTCUSD entries), or
  is listed for its class in `class_currencies`.
- **Windows**: `before_s`/`after_s` (15 min / 15 min); `news.windows` overrides by title regex:
  rate decisions 30 min before to 60 min after, NFP/CPI 15 min / 30 min.
- **Exits always pass.** Nothing is flattened before an event (holding through is the strategy's
  choice; daily strategies hold through events anyway).
- **Stale calendar**: no successful refresh for `stale_after_s` (36 h) blocks every new entry
  (`on_stale: block_entries`, default) or only alerts (`warn`). WARNING alert either way; an INFO
  line (log only) while a blackout is on.
- `python -m fluyt news [--offline] [--days N]` fetches once and prints the coming events with the
  symbols each one blocks, in your local time.

### Replayed prices (no network): `--replay`

`run --broker sim --replay FILE.csv` replaces every venue feed with a CSV of quotes, so the whole bot
(strategies, executor queue, risk gate, sim broker, journal, alerts, kill switch, restarts) runs end
to end with no venue connection, e.g. in the cloud or while the FX market is closed. Paper + sim
broker only; anything else refuses to start. Quotes go through the normal PriceBook checks and are
stamped with the local clock, so tick-age limits behave as live. Strategy network warm-up is skipped.

```bash
python -m fluyt.backtest download --symbols BTCUSD --interval 1m --start 2025-03-01 --end 2025-03-02
python -m fluyt.replay from-cache --symbols BTCUSD --interval 1m --start 2025-03-01 --end 2025-03-02 --out replay/btc.csv
python -m fluyt run --replay replay/btc.csv --replay-step 0.5      # one CSV time step every 0.5s
```

CSV: `t,symbol,bid,ask` (venue quote currency; rows with the same `t` are one step; `symbol` is an
instrument or `venue:VENUE_SYMBOL`). `--replay-end hold` (default) keeps re-publishing the last
prices, `loop` starts again, `stop` stops publishing (prices go stale and orders are rejected). For
a quick strategy check use `interval: 1s` and short lookbacks; also settable as `feeds.replay`.

## Forex and metals on OANDA (`fluyt/brokers/oanda`, `fluyt/feeds/oanda.py`)

Separate config: `config/fluyt.fx.example.yaml` (EUR/USD, GBP/USD, AUD/USD, USD/JPY, AUD/JPY, XAU/USD, XAG/USD).

```bash
cp config/fluyt.fx.example.yaml config/fluyt.fx.yaml
export OANDA_PRACTICE_API_TOKEN=...  OANDA_PRACTICE_ACCOUNT_ID=...   # practice account (fxpractice)
python -m fluyt --config config/fluyt.fx.yaml check --broker oanda
python -m fluyt --config config/fluyt.fx.yaml run --broker oanda --test-order EURUSD:buy:20 --round-trip --exit-after-test
python -m fluyt.backtest download --config config/fluyt.fx.yaml --symbols EURUSD --interval 1h --start 2025-01-01 --end 2025-12-31
```

| Variable | When |
|---|---|
| `OANDA_PRACTICE_API_TOKEN`, `OANDA_PRACTICE_ACCOUNT_ID` | paper config: price stream (also with `--broker sim`), `--broker oanda`, candle downloads (token only) |
| `OANDA_API_TOKEN`, `OANDA_ACCOUNT_ID` | live only (`mode: live` + `live_confirmed: true` + `--broker oanda --confirm-live`) |

- **Practice by default.** Hosts are code constants: `api-fxpractice` / `stream-fxpractice` unless the
  config is live. Practice and live tokens use different variable names, so a live token is never
  sent to practice. Tokens and account ids are never logged or put in alerts.
- **Price feed**: one streaming HTTP connection (`/pricing/stream`). Only `tradeable` prices are
  published; a closed or halted market publishes nothing, so the risk gate rejects orders as stale.
  OANDA sends a price only when it changes plus a heartbeat every ~5s; the heartbeat re-publishes
  the last tradeable price with a fresh timestamp (a live stream with no change means the price is
  unchanged), up to `feeds.oanda.restamp_max_age_s`. That is why FX tick-age limits are 10s.
- **Orders**: MARKET = FOK, LIMIT = IOC, `positionFill: REDUCE_FIRST` (net position, like the risk
  gate). `clientExtensions.id` = our client order id; `tag` lets `cancel_all` touch only Fluyt's own
  orders. Same error contract as Binance: only "definitely not received" (connect failure, 429,
  local rate cap) is retried; 5xx / timeouts / `CLIENT_ORDER_ID_ALREADY_EXISTS` are reconciled with
  `GET /orders/@<client id>` and never resubmitted. Units are rounded down to the instrument's
  precision. Startup refuses if the account currency differs from `base_currency`.
- **Market hours** (`Instrument.hours`: `24x7` | `fx` | `metals`, see `fluyt/markets.py`): while a
  session is closed, stale-price alerts are paused (one info note if a position is held over the
  weekend: gap risk). Holidays are not modelled.
- **JPY-quoted pairs (USD/JPY, AUD/JPY): quote-currency P&L.** The risk gate normally values a
  position as base-asset qty x price in USD, which ignores the quote leg (USD/JPY P&L would always
  read zero). For instruments quoted in a floating currency (`quote_pnl_symbols`: quote currency not
  the base and not a peg, i.e. no `fixed_rate` and `max_deviation_pct` > 2) the gate keeps the entry
  price in yen and books realized = (exit - entry) JPY x qty x rate at the fill, unrealized =
  (mark - entry) JPY x qty x latest rate. Limits and notionals stay in USD. Fills must carry
  `Fill.quote_price` (OANDA and sim do; `--broker binance` is refused for such configs); a fill
  without it trips the kill switch. The yen entry price is journaled, so restarts keep it. The JPY
  rate comes live from the USD_JPY stream; when stale, JPY pairs go stale and orders are rejected.
  Backtests convert JPY at one fixed `backtest.fx_rates.JPY`.
- **Forex backtests**: mid candles, so set `fee_bps: 0` and `slippage_bps` to about half the spread;
  `max_volume_participation: null` is required (OANDA volume is a tick count); weekends show up as
  "missing bars" warnings. Live strategy warm-up from OANDA candles is not implemented yet
  (`warmup_bars: 0`).

## MetaTrader 5: forex, gold, oil, indices, stock CFDs (`fluyt/brokers/mt5`, `fluyt/feeds/mt5.py`)

One MT5 account covers forex, metals, oil, index and stock CFDs. Windows only: the official
`MetaTrader5` package drives a running MT5 terminal on the same machine.

```bash
pip install -e .[mt5]                       # Windows
set MT5_DEMO_LOGIN=12345678                 # account number
set MT5_DEMO_PASSWORD=...
set MT5_DEMO_SERVER=Broker-Demo             # server name exactly as shown in the terminal
python -m fluyt --config config/fluyt.mt5.yaml check --broker mt5
python -m fluyt --config config/fluyt.mt5.yaml run --broker mt5 --test-order EURUSD:buy:1000 --max-notional 1500 --round-trip --exit-after-test
```

| env var | needed for |
|---|---|
| `MT5_DEMO_LOGIN`, `MT5_DEMO_PASSWORD`, `MT5_DEMO_SERVER` | paper config: price feed (also with `--broker sim`) and `--broker mt5` |
| `MT5_LOGIN`, `MT5_PASSWORD`, `MT5_SERVER` | live only (`mode: live` + `live_confirmed: true` + `--confirm-live`) |
| `MT5_TERMINAL_PATH` | optional: path to `terminal64.exe` |

- **Account checks at connect (fail closed):** the logged-in account must be the configured login and
  server, a DEMO account for paper and a REAL one for live, a NETTING account (hedging is refused:
  there a sell opens a second position instead of reducing the first), in the base currency (no cent
  accounts), with automated trading allowed and "Algo Trading" on in the terminal. Each symbol's
  profit currency must equal the instrument's `quote_ccy`.
- **One terminal session, one worker thread:** feed and adapter share it; every call has a deadline.
  A call still queued when its deadline passes never runs (so a late order can never go out); a call
  that started but did not finish is an unknown outcome and is reconciled from history.
- **Orders:** one market deal per order (FOK when the symbol allows it, else IOC), tagged with the
  `mt5.magic` number and the client id as comment (hashed when longer than 31 chars). LIMIT orders
  (the manual test order) are marketable deals capped by the limit; on market-execution symbols the
  server may fill slightly past it (`mt5_limit_breached` is logged). Quantity is in base units and
  converted to lots with the contract size, rounded DOWN. The minimum is usually 0.01 lot: 1,000 EUR
  on EURUSD, 1 oz on XAUUSD, hence `--max-notional 1500` for the test order.
- **Positions:** the reconciler compares MT5 net positions with the risk gate in BOTH directions
  (shorts included). Anything else on the bot's symbols in that account, such as a manual trade,
  trips the kill switch. Use a separate account for manual trading.
- **Not covered yet:** overnight swaps are not booked in the day P&L; index/oil daily breaks are not
  in the market-hours calendar; no MT5 history download for backtests; never tested against a real
  terminal (only an in-memory stand-in).

## Bonds and reksa dana advisor (`fluyt/advisor`, recommendation only)

`python -m fluyt advise` ranks Indonesian retail government bonds (SBN ritel: ORI, SR, SBR, ST) and
mutual funds (reksa dana) and prints the top picks; `--send` also sends them to Telegram (same
`FLUYT_TELEGRAM_BOT_TOKEN` / `FLUYT_TELEGRAM_CHAT_ID` as alerts); `--loop` repeats every
`advisor.interval_s` (weekly). **It never buys anything**: it is a separate command, not part of
`run`, and imports nothing from the executor, risk gate or brokers (a test enforces this). You buy
by hand in your bank / Bibit / Bareksa app.

Data:
- **Reksa dana**: pasardana.id's internal JSON API (fund list + per-fund snapshot: daily NAV, AUM,
  fees). Free, no key, plain HTTPS, but **undocumented**, so it can change without notice. Tested
  live 2026-12-18: ~1,540 funds listed, ~265 IDR money-market + fixed-income funds pass the AUM and
  freshness pre-filter, and a full run takes ~7 minutes. Results are cached in `state/advisor_funds.json`; if the site fails the
  report uses the cache and says how old it is. `advisor.fund_files` adds a hand-made CSV
  (see `config/reksadana.example.csv`), which also overrides a pasardana fund of the same name.
- **SBN ritel**: `config/sbn_retail.csv`, maintained by hand. DJPPR publishes offers as web pages and
  PDFs, not a feed, so add each new series (coupon, dates) when it is announced. The report lists
  open offers, ones opening within `sbn_upcoming_days`, and recent ORI/SR still tradable.
- **FR series (secondary market)**: not covered; no free, code-reachable price source was found.
- Benchmarks (`bi_rate_pct`, `deposit_rate_pct`) are config values: update them when they change.

Ranking: per category, `1y return - vol_penalty x volatility - drawdown_penalty x |max drawdown|`
(1y return is NAV change, so already after the fund's own fees). Funds are skipped below
`filters.min_aum_idr` (Rp100 miliar), with under a year of history, or with NAV older than 14 days.
Default categories are money market and fixed income; add `balanced` / `equity` to see more.
SBN coupons are shown after the 10% final tax, deposits after 20%.

## Executor (`fluyt/execution`)

The only code path that places orders.

```python
from fluyt.config import load_config
from fluyt.execution import LogSink, OrderExecutor, PaperBroker
from fluyt.risk import KillSwitch, RiskGate

app = load_config()                                   # config/fluyt.yaml, paper by default
kill = KillSwitch(app.risk.kill_switch_file)
gate = RiskGate(app.risk, kill)
sink = LogSink(app.executor.log_path); sink.start()   # JSONL, written off the trading path
ex = OrderExecutor.from_config(app, gate, PaperBroker(prices), prices, kill, sink)
asyncio.create_task(ex.run())                         # exactly one consumer
report = await ex.submit(order)                       # FILLED / REJECTED / FAILED / UNKNOWN
```

Per order, in one task, strictly one at a time: kill switch, duplicate id, mark price present and
fresh, `RiskGate.check`, broker submit (timeout + retry with backoff only on errors that prove the
order was not accepted), then `on_fill` / `on_reject_or_cancel`. A timeout or unexpected error is
never resubmitted: the executor asks the broker for the order by `client_order_id`, and if it still
can't tell, it trips the kill switch. Kill switch trips (flag, other thread, or sentinel file) cancel
open broker orders; daily-loss halts flatten if `risk.flatten_on_daily_loss` is set.

## Monitoring and alerts (`fluyt/monitoring`)

Off the trading path: the executor's log sink and the feed manager only `put_nowait` events into a
bounded queue; the monitor's own tasks poll kill switch, daily loss and held-position prices
(read-only) and deliver alerts through per-sink queues with timeout + retry/backoff.

```python
from fluyt.monitoring import build_monitoring

mon, sink = build_monitoring(app, gate, prices, feed_health=feeds.health)  # fails fast if a sink lacks env
ex = OrderExecutor.from_config(app, gate, broker, prices, kill, sink)     # sink replaces LogSink
feeds = FeedManager(..., on_event=mon.on_feed_event)
sink.start(); mon.start()
```

Sinks: `log` (always on) and `telegram` (`FLUYT_TELEGRAM_BOT_TOKEN`, `FLUYT_TELEGRAM_CHAT_ID` from
env; token is never logged). CRITICAL: kill switch, unknown broker state, daily loss limit, failed
flatten, cancel_all failure, fill mismatch, stale price on a held position, silent feed, FX
unavailable. WARNING: feed disconnects, stale symbols, broker unavailable. Unresolved alerts repeat
every `renotify_s`; a RESOLVED message follows when they clear.

Tests: `python -m pytest`.

## Market data feeds (`fluyt/feeds`)

One asyncio task per feed, plus a staleness watchdog. Prices reach the risk gate, the executor and
strategies in **account base currency** (`base_currency`, default USD).

```python
from fluyt.feeds import FeedManager

feeds = FeedManager(app, gate, on_event=monitor.on_feed_event)  # gate: RiskGate (update_price)
feeds.start()                                   # one task per feed + watchdog
ex = OrderExecutor.from_config(app, gate, PaperBroker(feeds.book), feeds.book, kill, sink)
ticks = feeds.book.subscribe()                  # asyncio.Queue[Tick] for strategies, drop-oldest
feeds.health()                                  # {"binance": FeedHealth(connected, last_msg_ts, ...)}
```

- `instruments:` maps internal symbols (`Order.symbol`, `risk.symbols`) to venue listings; broker
  adapters use the same map. `Order.qty` is in `base_asset` units.
- **Quote currency → base currency** (`feeds.fx`): every quote currency other than the base needs a
  rate, or config fails to load. A rate is either an explicit `fixed_rate` or a live reference pair
  (USDT: `1 / mid(USDCUSDT)`, assuming USDC = 1 USD). A live rate older than `max_age_s` or further
  than `max_deviation_pct` from `expected_rate` is refused: no prices are published in that
  currency, they go stale, and the gate/executor reject orders (fail closed). `FxRates.to_base()`
  is sync and returns `None` when there is no trustworthy rate.
- Quotes are skipped when non-positive, crossed or wider than `max_spread_pct`. A move larger than
  `max_jump_pct` is held until `jump_confirm_ticks` consecutive ticks confirm it.
- Binance: combined `<symbol>@bookTicker` stream, public endpoints, no keys. Testnet by default
  (`wss://stream.testnet.binance.vision`); `wss://data-stream.binance.vision` for mainnet prices.
  bookTicker has no exchange timestamp, so tick time is local receive time. Reconnects with capped
  exponential backoff + jitter on errors, server shutdown notices, `silent_after_s` without a
  message, and before Binance's 24h connection limit.
- Events (`FeedEvent`, via `on_event`): connected, disconnected, reconnecting, symbol_stale,
  symbol_recovered, feed_silent (always followed by a reconnect; cleared by connected),
  fx_unavailable, fx_recovered, error. Each fires once per transition.

## Strategies (`fluyt/strategy`)

One interface for live and backtest. A strategy is sync, deterministic, does no I/O, never reads
the clock, and is picklable. It returns `OrderIntent`s; it never places orders.

```python
from fluyt.strategy import Bar, OrderIntent, PortfolioView, Strategy

class MyStrategy(Strategy):
    strategy_id = "my_v1"            # [A-Za-z0-9_-]{1,10}, part of client_order_id
    symbols = ("BTCUSD",)
    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]: ...
    def on_fill(self, fill) -> None: ...  # optional
```

- `Bar`: OHLCV in base currency; the strategy sees it at `end_ts` (bar close).
- `OrderFactory` turns intents into `Order`s for both paths: `client_order_id =
  <strategy_id>-<run_id>-<seq>` (Binance-safe, random `run_id` per start so ids never repeat),
  `asset_class` from `risk.symbols`, `tick_ts = bar.end_ts`.
- `StrategyHost(factory, mode="process")` keeps the strategy in its own worker process, so its
  compute never blocks the event loop; a timeout or exception yields no orders.
- Live: `StrategyRunner(host, factory, executor, feeds.book, gate, interval_s)` builds bars from
  `PriceBook` ticks (`BarBuilder`) and sends orders only through `executor.submit`. A strategy that
  errors `max_consecutive_errors` times in a row is stopped.
- Optional `warm_up(bars)`: live only, completed history fed before the first live bar (state only,
  no orders).

### Configured strategies (`strategies:` in the config)

`python -m fluyt run` starts every entry with `enabled: true` (paper / testnet by default; skip
with `--no-strategies`). Each gets its own `StrategyHost`, a fresh random `run_id` (order ids never
repeat across restarts) and a `StrategyRunner` that submits only via the executor. A runner that
stops raises a critical alert; its open position is NOT closed. A bad spec or bad params refuse
startup before anything connects. Backtest an entry by name (params, interval, symbol from the
config): `python -m fluyt.backtest run --strategy ma_btc --start ... --end ...`.

Warm-up (`warmup_bars`, `warmup_url`): fetches that many completed klines at start so indicators
are primed. `warmup_url` must be the same network as `feeds.binance.ws_url` (testnet history for
testnet prices; startup refuses a mix). A failed warm-up alerts and the strategy warms up on live
bars instead. Historical prices are converted at the current FX rate. Strategies on MetaTrader 5
symbols read their history from the terminal instead (no `warmup_url`; symbols must be quoted in the
account currency). `warmup_interval` sets a different bar size for the history, e.g. `1d` for a
strategy that runs on `1h` bars but works on daily closes.

### MA crossover (`fluyt/strategies/ma_crossover.py`) - pipeline test strategy

Long-only SMA crossover on one symbol (example config: BTCUSD, 1h, fast 20 / slow 50, 0.001 BTC).
Buys `qty` at MARKET when fast crosses above slow while flat; sells what it holds when fast < slow
(retried each bar until filled; a missed entry is not chased). It tracks its own position from its
fills, so it never sells inventory it did not buy, and with `buy_fee_in_base` it subtracts the BTC
taken as Binance buy commission and rounds sells down to `lot_step`. Not meant to make money.

For a quick end-to-end testnet check set `interval: 1m` and `enabled: true`, then
`python -m fluyt run --broker binance` (or `--broker sim`).

### Range trading, EUR/GBP (`fluyt/strategies/range_combo.py`) - demo only

`eurgbp_range` in `config/fluyt.mt5.example.yaml` (disabled). Once a day (20:00 UTC) it buys EUR/GBP when
the close first drops more than 2 standard deviations below its 50-day average and sells when it rises that far
above. It exits at the average, at a stop 3 standard deviations further out, or after 50 days, checked every
hour. One position, never added to, 0.5% of `capital` at risk. Optional switches, all off: `fib` (enter only near
a 38.2 / 50 / 61.8% level), `reversal` (wait until price has turned), `trailing` and `take_profit_pct`.

Results on Fed daily rates, after spread and swaps, as average result per trade in % of the amount risked:

| EUR/GBP | 1999-2008 | 2009-2017 | 2018-2026 |
|---|---|---|---|
| plain (127 trades) | -14% | +13% | +16% |
| all four switches on (42 trades) | 0% | -8% | +6% |

None of it is beyond luck, so it is for a demo account only. Compare every combination with
`python research/fx_ideas/combo_report.py`.

- `legs: [EURUSD, GBPUSD]` is needed live: EURGBP prices reach strategies converted to USD, which is not the pair's
  own price. All three symbols must be in the config.
- Exits are market orders sent by the bot. There is no stop order at the broker, so if the bot or the PC is off, nothing
  closes the position.
- 0.01 lot is 1,000 EUR. With 0.5% risk, `capital` under roughly 4,000-5,000 USD usually gives no trade.
- Don't trade EURGBP by hand or with another strategy on the same account.

### Crypto trend ensemble (`fluyt/strategies/trend_ensemble.py`) - research candidate

Long/flat on BTC + ETH, daily bars, MARKET orders (`crypto_trend` in the example config, disabled).
Each day it averages three classic trend votes over 20/50/100/200 days: momentum (close vs the close
n days ago), price vs its n-day average, and breakout (long after a close at the n-day high, flat
after a close at the n/2-day low). The vote (0..1) times a volatility target (0.5 a year for the
book) sets each coin's share of a fixed `capital`, capped at half each; it trades only when the
target moves more than 20%, and sizes sells to what the wallet holds after Binance's buy fee.

Backtest 2018-03 .. 2026-12 through the real executor and risk gate (fee 10 bp + slippage 5 bp,
fixed 10k sizing): Sharpe 1.13, max drawdown 16% of equity (38% of capital at the worst point),
buy-and-hold 50/50 Sharpe 0.52 with an 81% drawdown. Rules were chosen on 2018-2022; holdout
2023-2026 Sharpe 0.87 (buy-and-hold 0.61), max drawdown 9% (68%). It earns most of its edge by
being out of the market in crashes, and lags buy-and-hold in strong bull years (2020-2021, 2023-2024).
Same rules on BNB, XRP, LTC, ADA (never used to design them): better Sharpe than holding on all four.
Details and every robustness run: `python research/crypto_trend_report.py` (needs
`config/fluyt.crypto-backtest.yaml` data); design grid `research/crypto_trend_grid.py`; the FX
carry study that was rejected: `research/fx_carry_study.py`.

## Backtesting (`fluyt/backtest`)

Historical bars -> strategy -> `OrderFactory` -> the **real** `OrderExecutor` -> the **real**
`RiskGate` -> `SimBroker`. Only the broker, the clock and the price source are simulated.

```bash
python -m fluyt.backtest download --symbols BTCUSD --interval 1h --start 2025-01-01 --end 2025-12-31
python -m fluyt.backtest run --strategy my.module:MyStrategy --symbols BTCUSD --interval 1h \
    --start 2025-01-01 --end 2025-12-31 --out results/my_v1
```

- Data: Binance spot klines from the public market-data API (`data-api.binance.vision`, no keys;
  mainnet history, since testnet history is not meaningful), cached as one CSV per
  venue/symbol/interval/UTC day under `backtest.data_dir` (consecutive missing days are fetched in
  one request of up to 1000 klines, then split per day). Unfinished days are never cached;
  missing days fail the run; gaps (outages) are reported. Prices are converted to base currency
  with `backtest.fx_rates` (or a `feeds.fx` fixed rate). The live USDCUSDT reference is not
  replayed.
- Fill model (`backtest:` config): the order reaches the venue at bar close + `latency_s` and fills
  at the open of the bar trading then, moved `slippage_bps` against you; `fee_bps` on notional;
  at most `max_volume_participation` of that bar's volume (rest unfilled, IOC); spot rules (no
  shorting, buys need cash). Limit orders are IOC.
- Per timestamp: day rollover (`gate.reset_day`), marks into the gate, daily-loss flatten if
  `risk.flatten_on_daily_loss`, then the strategy, then its orders, one at a time.
- Output: PnL, return, annualized Sharpe (daily returns, `annualization_days`), max drawdown,
  orders/fills/partials, rejects by reason (`risk:<code>`, `broker:<reason>`), fees, turnover,
  closed trades, win rate; `--out` also writes `equity.csv` and `fills.csv`.
- From a live process, use `run_backtest_in_process(...)`: it runs in a separate process.
