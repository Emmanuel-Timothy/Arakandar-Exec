"""Fluyt runtime: builds and runs feeds, risk gate, monitoring, broker and the ONE executor.

ORDER PATH: this module creates the only OrderExecutor. Anything that wants an order placed
(strategies later, the manual test order now) calls `runtime.executor.submit(order)`.
Nothing here talks to the broker except startup (`start`), the reconciler (read-only: order
status and balances) and the shutdown backstop (`cancel_all`), none of which place orders.

Restart safety (order journal, executor.journal_path):
  build:  lock + load the journal, rebuild risk-gate positions / day PnL, seed used order ids
  start:  broker.start -> compact journal -> reconcile orders left open by the last run (unknown
          after settle -> kill switch) -> roll the trading day if it changed -> check positions
          against broker balances (mismatch -> kill switch) -> executor -> background tasks
          (reconciler, day rollover, external heartbeat)

Broker choice:
  sim     - PaperBroker: simulated fills at the live feed price. No keys, nothing leaves the box.
  binance - BinanceBroker: TESTNET unless the config is live (mode: live + live_confirmed: true).
  binance_futures - BinanceFuturesBroker: USD-M perpetuals (shorts, isolated margin, low fixed
            leverage), futures TESTNET (demo-fapi.binance.com) unless the config is live.
  oanda   - OandaBroker: PRACTICE account unless the config is live.
  mt5     - Mt5Broker: MetaTrader 5 DEMO account unless the config is live (Windows + running
            terminal; the feed and the adapter share one terminal session).
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from collections.abc import Callable, Mapping
from enum import StrEnum
from typing import Any

from fluyt.brokers.binance import BinanceBroker
from fluyt.brokers.binance_futures import BinanceFuturesBroker
from fluyt.brokers.mt5 import Mt5Broker
from fluyt.brokers.oanda import OandaBroker
from fluyt.config import AppConfig
from fluyt.execution import Broker, OrderExecutor, PaperBroker
from fluyt.execution.broker import call_with_retry
from fluyt.execution.journal import JournalError, OrderJournal
from fluyt.execution.reconcile import Reconciler, restore_gate
from fluyt.feeds import FeedManager
from fluyt.feeds.events import FeedEvent
from fluyt.monitoring import AlertSink, Monitor, build_monitoring
from fluyt.monitoring.heartbeat import ENV_URL as HEARTBEAT_ENV, Heartbeat
from fluyt.news import EventCalendar, NewsFeed, build_calendar
from fluyt.risk import KillSwitch, RiskGate
from fluyt.risk.day import day_key

log = logging.getLogger("fluyt.runtime")


class BrokerKind(StrEnum):
    SIM = "sim"
    BINANCE = "binance"
    BINANCE_FUTURES = "binance_futures"
    OANDA = "oanda"
    MT5 = "mt5"


# Largest quote->base rate move the risk gate's base-leg P&L may ignore: a quote currency pegged
# to the base (USDT ~ USD) is fine; a floating one (JPY) needs quote-currency P&L.
PEG_MAX_DEVIATION_PCT = 2
QUOTE_PNL_BROKERS = frozenset({"sim", "oanda", "mt5"})  # brokers whose fills carry Fill.quote_price


def quote_pnl_symbols(app: AppConfig) -> list[str]:
    """Instruments quoted in a floating foreign currency (USD/JPY, AUD/JPY). Valuing only their
    base leg would read USD/JPY P&L as zero and miss the yen move on AUD/JPY, so the risk gate
    tracks their P&L in the quote currency (RiskGate quote_pnl_symbols)."""
    out = []
    for sym, ins in app.instruments.items():
        if ins.quote_ccy == app.base_currency:
            continue
        fx = app.feeds.fx.get(ins.quote_ccy)
        if fx is None or (fx.fixed_rate is None and fx.max_deviation_pct > PEG_MAX_DEVIATION_PCT):
            out.append(sym)
    return sorted(out)


class StartupError(RuntimeError):
    """Refused to start: config/env is unsafe or incomplete. Nothing was placed."""


# Brokers whose adapter has get_account (equity + margin level for risk.leverage).
ACCOUNT_BROKERS = frozenset({"oanda", "mt5", "binance_futures"})


def preflight(app: AppConfig, broker: BrokerKind, *, confirm_live: bool) -> None:
    """Safety checks before anything is built. Raises StartupError."""
    if app.risk.kill_switch_file is None:
        raise StartupError("risk.kill_switch_file must be set so the kill switch is reachable "
                           "from outside the process (python -m fluyt kill)")
    qsyms = quote_pnl_symbols(app)
    if qsyms and broker.value not in QUOTE_PNL_BROKERS:
        raise StartupError(f"--broker {broker.value} does not report quote-currency fill prices, needed "
                           f"for {', '.join(qsyms)}")
    if app.feeds.replay is not None and (app.is_live or broker is not BrokerKind.SIM):
        raise StartupError("feeds.replay (replayed prices) is only allowed in paper mode with --broker sim")
    if app.is_live:
        if broker is BrokerKind.SIM:
            raise StartupError("live config needs a real broker (--broker binance|binance_futures|oanda|mt5)")
        if not confirm_live:
            raise StartupError("config is LIVE (real money). Pass --confirm-live to start.")
    lev = app.risk.leverage
    if lev is not None and lev.require_broker_equity and app.is_live and broker.value not in ACCOUNT_BROKERS:
        raise StartupError(f"risk.leverage.require_broker_equity needs a broker that reports account equity "
                           f"({', '.join(sorted(ACCOUNT_BROKERS))}); --broker {broker.value} does not")
    if broker is BrokerKind.BINANCE:
        if app.binance is None:
            raise StartupError("--broker binance needs a `binance:` section in the config")
        if not any(i.venue == "binance" for i in app.instruments.values()):
            raise StartupError("--broker binance needs at least one instrument with venue: binance")
    if broker is BrokerKind.BINANCE_FUTURES:
        if app.binance_futures is None:
            raise StartupError("--broker binance_futures needs a `binance_futures:` section in the config")
        if app.risk.margin is None or app.risk.leverage is None:
            raise StartupError("--broker binance_futures needs `risk.margin:` and `risk.leverage:` sections")
        if not any(i.venue == "binance_futures" for i in app.instruments.values()):
            raise StartupError("--broker binance_futures needs at least one instrument with venue: binance_futures")
    if broker is BrokerKind.OANDA:
        if app.oanda is None:
            raise StartupError("--broker oanda needs an `oanda:` section in the config")
        if not any(i.venue == "oanda" for i in app.instruments.values()):
            raise StartupError("--broker oanda needs at least one instrument with venue: oanda")
    if broker is BrokerKind.MT5:
        if app.mt5 is None:
            raise StartupError("--broker mt5 needs an `mt5:` section in the config")
        if not any(i.venue == "mt5" for i in app.instruments.values()):
            raise StartupError("--broker mt5 needs at least one instrument with venue: mt5")
    venues = {i.venue for i in app.instruments.values()}
    if broker is not BrokerKind.SIM and venues - {broker.value}:
        raise StartupError(f"--broker {broker.value} cannot trade instruments on {sorted(venues - {broker.value})}; "
                           "use one venue per config")


def missing_env(app: AppConfig, broker: BrokerKind, env: Mapping[str, str]) -> list[str]:
    """Names (never values) of required env vars that are not set."""
    from fluyt.brokers.binance.adapter import ENV_LIVE, ENV_TESTNET
    from fluyt.brokers.binance_futures import ENV_LIVE as BF_LIVE, ENV_TESTNET as BF_TESTNET
    from fluyt.mt5 import env_names as mt5_env_names
    from fluyt.oanda import env_names as oanda_env_names
    need: list[str] = []
    if broker is BrokerKind.BINANCE:
        need += ENV_LIVE if app.is_live else ENV_TESTNET
    if broker is BrokerKind.BINANCE_FUTURES:
        need += BF_LIVE if app.is_live else BF_TESTNET
    oanda_feed = app.feeds.replay is None and any(i.venue == "oanda" for i in app.instruments.values())
    if broker is BrokerKind.OANDA or oanda_feed:
        need += oanda_env_names(app.is_live)  # the OANDA price stream needs the token too
    mt5_feed = app.feeds.replay is None and any(i.venue == "mt5" for i in app.instruments.values())
    if broker is BrokerKind.MT5 or mt5_feed:
        need += mt5_env_names(app.is_live)  # the feed logs into the terminal too
    return [n for n in dict.fromkeys(need) if not env.get(n, "").strip()]


class Runtime:
    """Wiring only. Build (sync, no I/O) -> await start() -> ... -> await shutdown()."""

    def __init__(self, app: AppConfig, broker: BrokerKind = BrokerKind.SIM, *,
                 env: Mapping[str, str] | None = None, confirm_live: bool = False,
                 feed_connect: Callable[..., Any] | None = None,
                 alert_sinks: list[AlertSink] | None = None,
                 broker_kw: dict[str, Any] | None = None,
                 heartbeat_kw: dict[str, Any] | None = None,
                 news_fetch: Callable[..., Any] | None = None,
                 mt5_module: Any = None,
                 clock: Callable[[], float] = time.time) -> None:
        preflight(app, broker, confirm_live=confirm_live)
        env = os.environ if env is None else env
        if miss := missing_env(app, broker, env):
            raise StartupError(f"missing env vars: {', '.join(miss)}")
        self.app, self.broker_kind, self._clock = app, broker, clock
        self.kill = KillSwitch(app.risk.kill_switch_file, persist=app.risk.persist_kill_switch)
        self.calendar: EventCalendar | None = None
        self.news: NewsFeed | None = None
        if app.news.enabled:  # entry blackouts around scheduled events (fluyt.news)
            self.calendar = build_calendar(app.news, app.instruments,
                                           {s: v.asset_class for s, v in app.risk.symbols.items()},
                                           clock=clock)
            self.news = NewsFeed(app.news, self.calendar, on_event=self._feed_event, clock=clock,
                                 **({"fetch": news_fetch} if news_fetch else {}))
            try:
                self.news.load_startup()
            except (OSError, ValueError) as e:
                raise StartupError(f"news: {e}") from None
        risk = app.risk
        if risk.leverage is not None and risk.leverage.require_broker_equity and broker.value not in ACCOUNT_BROKERS:
            # Paper only (preflight refuses live): the cap uses capital + P&L instead.
            log.warning("--broker %s reports no account equity: risk.leverage.require_broker_equity "
                        "ignored for this paper run", broker.value)
            risk = risk.model_copy(update={"leverage": risk.leverage.model_copy(
                update={"require_broker_equity": False})})
        self.gate = RiskGate(risk, self.kill, quote_pnl_symbols=quote_pnl_symbols(app),
                             blackout=self.calendar)
        self.journal = OrderJournal(app.executor.journal_path, fsync=app.executor.journal_fsync)
        try:
            self.journal.lock()
            self._jstate = self.journal.load()
            restore_gate(self.gate, self._jstate)
        except JournalError as e:
            self.journal.close()
            raise StartupError(f"order journal: {e}") from None
        except Exception as e:  # noqa: BLE001 - a journal we cannot replay: never guess
            self.journal.close()
            raise StartupError(f"order journal replay failed: {e!r}") from None
        # Feeds and monitoring need each other: the monitor reads feed health, feeds emit events
        # to the monitor. The forwarder is bound before any feed task starts.
        self.monitor: Monitor | None = None
        try:
            self.feeds = FeedManager(app, self.gate, on_event=self._feed_event, clock=clock, env=env,
                                     mt5_module=mt5_module,
                                     **({"connect": feed_connect} if feed_connect else {}))
        except RuntimeError as e:  # e.g. missing MT5 credentials: names only, never values
            self.journal.close()
            raise StartupError(str(e)) from None
        try:
            self.monitor, self.sink = build_monitoring(
                app, self.gate, self.feeds.book, feed_health=self.feeds.health, env=env,
                sinks=alert_sinks, clock=clock)
        except ValueError as e:  # e.g. telegram sink configured but its env vars are missing
            raise StartupError(f"monitoring: {e}") from None
        self.broker: Broker = self._build_broker(env, broker_kw or {})
        self.executor = OrderExecutor.from_config(app, self.gate, self.broker, self.feeds.book,
                                                  self.kill, self.sink, journal=self.journal,
                                                  seen_ids=self._jstate.ids)
        self.reconciler = Reconciler(app.executor, self.executor, self.broker, self.gate,
                                     self.journal, self.kill, self.sink, clock=clock)
        self.heartbeat = self._build_heartbeat(env, heartbeat_kw or {})
        self._exec_task: asyncio.Task[None] | None = None
        self._bg: list[asyncio.Task[None]] = []
        self._started = False
        self._closed = False

    def _feed_event(self, ev: FeedEvent) -> None:
        if self.monitor is not None:
            self.monitor.on_feed_event(ev)

    def _build_broker(self, env: Mapping[str, str], kw: dict[str, Any]) -> Broker:
        if self.broker_kind is BrokerKind.SIM:
            return PaperBroker(self.feeds.book)
        try:
            if self.broker_kind is BrokerKind.MT5:
                if self.feeds.mt5_session is None:
                    raise RuntimeError("--broker mt5 needs MT5 instruments (no MT5 session)")
                return Mt5Broker.from_config(self.app, None, self.feeds.fx.to_base,
                                             self.feeds.mt5_session, emit=self.sink.emit, **kw)
            if self.broker_kind is BrokerKind.OANDA:
                return OandaBroker.from_config(self.app, None, self.feeds.fx.to_base, env=env,
                                               emit=self.sink.emit, **kw)
            if self.broker_kind is BrokerKind.BINANCE_FUTURES:
                return BinanceFuturesBroker.from_config(self.app, None, self.feeds.fx.to_base, env=env,
                                                        emit=self.sink.emit, **kw)
            return BinanceBroker.from_config(self.app, None, self.feeds.fx.to_base, env=env,
                                             emit=self.sink.emit, **kw)
        except RuntimeError as e:  # missing keys / section: refuse cleanly, never echo values
            raise StartupError(str(e)) from None

    def _build_heartbeat(self, env: Mapping[str, str], kw: dict[str, Any]) -> Heartbeat | None:
        m = self.app.monitoring
        url = env.get(HEARTBEAT_ENV, "")
        if not url:
            if m.heartbeat_required:
                raise StartupError(f"monitoring.heartbeat_required is set but {HEARTBEAT_ENV} is not")
            log.warning("no %s: nobody outside this process will notice if it dies", HEARTBEAT_ENV)
            return None
        try:
            return Heartbeat(url, interval_s=m.heartbeat_interval_s, timeout_s=m.heartbeat_timeout_s,
                             retries=m.heartbeat_retries, healthy=self.healthy, emit=self.sink.emit,
                             **kw)
        except ValueError as e:
            raise StartupError(str(e)) from None

    def healthy(self) -> bool:
        """Process is doing its job: the executor task is alive. (A tripped kill switch is still
        healthy here: the process is up and alerting; Telegram reports the halt.)"""
        t = self._exec_task
        return t is not None and not t.done() and not self._closed

    @property
    def mode(self) -> str:
        return "LIVE" if self.app.is_live else "PAPER"

    @property
    def venue(self) -> str:
        if self.broker_kind is BrokerKind.SIM:
            rp = self.app.feeds.replay
            return "simulated fills (PaperBroker)" + (f", REPLAYED prices from {rp.path}" if rp else "")
        return getattr(self.broker, "base_url", "binance")

    @property
    def executor_task(self) -> asyncio.Task[None] | None:
        return self._exec_task

    async def start(self) -> None:
        """Logs and alerts first (so startup failures are reported), then feeds, then the broker
        (fails closed: no executor until the adapter has loaded symbol rules), then the executor."""
        if self._started:
            raise RuntimeError("runtime already started")
        self._started = True
        self.sink.start()
        assert self.monitor is not None
        self.monitor.start()
        self.sink.emit("runtime_starting", mode=self.mode, broker=self.broker_kind.value,
                       venue=self.venue)
        self.feeds.start()
        start = getattr(self.broker, "start", None)
        if start is not None:
            await start()
        await self._recover()
        self._exec_task = asyncio.create_task(self.executor.run(), name="fluyt-executor")
        await asyncio.sleep(0)  # let run() claim the single-consumer slot
        self._bg = [asyncio.create_task(self.reconciler.run(), name="fluyt-reconciler"),
                    asyncio.create_task(self._day_loop(), name="fluyt-day")]
        if self.heartbeat is not None:
            self._bg.append(asyncio.create_task(self.heartbeat.run(), name="fluyt-heartbeat"))
        if self.news is not None:
            self._bg.append(asyncio.create_task(self.news.run(), name="fluyt-news"))

    async def _recover(self) -> None:
        """Before the executor takes orders: settle the last run's loose ends."""
        st = self._jstate
        await asyncio.to_thread(self.journal.compact, st, self.gate.export_state())
        if st.open:
            log.warning("%d order(s) were in flight when Fluyt last stopped: reconciling",
                        len(st.open))
        self.sink.emit("recovery_started", open_orders=len(st.open),
                       positions={s: str(p.qty) for s, p in self.gate.positions.items()},
                       day=self.gate.day, realized_today=str(self.gate.realized_today))
        await self.reconciler.resolve_open(startup=True)
        await self._roll_day_if_needed()
        try:
            await self.reconciler.check_positions()
        except Exception as e:  # noqa: BLE001 - unverified positions: do not trade on them
            self.kill.trip(f"startup position check failed: {e!r}")
            self.sink.emit("reconciler_error", error=f"startup position check: {e!r}")
        try:
            await self.reconciler.check_account()
        except Exception as e:  # noqa: BLE001 - entries wait for a snapshot if one is required
            self.sink.emit("reconciler_error", error=f"startup account check: {e!r}")

    async def _roll_day_if_needed(self) -> None:
        day = day_key(self._clock(), self.app.risk.day_rollover_utc)
        if self.gate.day != day:
            await self.executor.roll_day(day)

    async def _day_loop(self) -> None:
        while True:
            await asyncio.sleep(1.0)
            try:
                await self._roll_day_if_needed()
            except Exception as e:  # noqa: BLE001
                self.sink.emit("reconciler_error", error=f"day rollover: {e!r}")

    async def wait_for_price(self, symbol: str, timeout_s: float) -> bool:
        """True once the book has a quote no older than the executor's max_quote_age_s."""
        deadline = self._clock() + timeout_s
        while True:
            q = self.feeds.book.latest(symbol)
            if q is not None and self._clock() - q.ts <= self.app.executor.max_quote_age_s:
                return True
            if self._clock() >= deadline:
                return False
            await asyncio.sleep(0.1)

    async def shutdown(self, reason: str = "shutdown") -> None:
        """Stop taking orders, finish the order in flight, cancel anything resting at the broker,
        stop feeds, then flush alerts and logs. Safe to call more than once."""
        if self._closed:
            return
        self._closed = True
        log.info("shutting down: %s", reason)
        self.sink.emit("runtime_stopping", reason=reason)
        for t in self._bg:
            t.cancel()
        await asyncio.gather(*self._bg, return_exceptions=True)
        await self.executor.stop()
        if self._exec_task is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(asyncio.shield(self._exec_task),
                                       self.app.executor.broker_timeout_s * 3)
            if not self._exec_task.done():  # stuck broker call: cancelling trips the kill switch
                self._exec_task.cancel()
                with contextlib.suppress(BaseException):
                    await self._exec_task
        if self._started:
            await self._cancel_all()
        await self.feeds.stop()
        close = getattr(self.broker, "close", None)
        if close is not None:
            with contextlib.suppress(Exception):
                await close()
        if self.heartbeat is not None:
            with contextlib.suppress(Exception):
                await self.heartbeat.close()
        self.journal.close()
        assert self.monitor is not None
        with contextlib.suppress(Exception):
            await asyncio.wait_for(self.monitor.close(), self.app.monitoring.sink_timeout_s * 2)
        self.sink.emit("runtime_stopped", reason=reason)
        await self.sink.close()

    async def _cancel_all(self) -> None:
        """Backstop: orders are IOC so nothing should rest, but never leave something working."""
        c = self.app.executor
        try:
            await call_with_retry(self.broker.cancel_all, timeout=c.broker_timeout_s,
                                  retries=c.broker_retries, backoff_base=c.backoff_base_s,
                                  backoff_max=c.backoff_max_s, retry_on_timeout=True)
            self.sink.emit("shutdown_cancel_all_ok")
        except Exception as e:  # noqa: BLE001
            log.critical("cancel_all on shutdown FAILED: %r. Check open orders at the broker.", e)
            self.sink.emit("cancel_all_failed", error=repr(e))  # monitor alerts on this
