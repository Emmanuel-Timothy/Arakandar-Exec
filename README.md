# Arakandar-Exec
Current State: ARAKANDAR Exec 1: Fluyt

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
