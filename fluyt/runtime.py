"""Fluyt runtime: builds and runs feeds, risk gate, monitoring, broker and the ONE executor.

ORDER PATH: this module creates the only OrderExecutor. Anything that wants an order placed
(strategies later, the manual test order now) calls `runtime.executor.submit(order)`.
Nothing here talks to the broker except startup (`start`) and the shutdown backstop
(`cancel_all`), which never places orders.

Broker choice:
  sim     - PaperBroker: simulated fills at the live feed price. No keys, nothing leaves the box.
  binance - BinanceBroker: TESTNET unless the config is live (mode: live + live_confirmed: true).
  oanda   - OandaBroker: PRACTICE account unless the config is live.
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
from fluyt.brokers.oanda import OandaBroker
from fluyt.config import AppConfig
from fluyt.execution import Broker, OrderExecutor, PaperBroker
from fluyt.execution.broker import call_with_retry
from fluyt.feeds import FeedManager
from fluyt.feeds.events import FeedEvent
from fluyt.monitoring import AlertSink, Monitor, build_monitoring
from fluyt.risk import KillSwitch, RiskGate

log = logging.getLogger("fluyt.runtime")


class BrokerKind(StrEnum):
    SIM = "sim"
    BINANCE = "binance"
    OANDA = "oanda"


# Largest quote->base rate move the risk gate's single-leg P&L may ignore: a quote currency pegged
# to the base (USDT ~ USD) is fine; a floating one (JPY) is not. See untracked_quote_pnl.
PEG_MAX_DEVIATION_PCT = 2


def untracked_quote_pnl(app: AppConfig) -> list[str]:
    """Instruments whose P&L the risk gate cannot value. The gate values a position as qty of the
    BASE asset times its price in base currency. For a pair quoted in a floating foreign currency
    (USD/JPY, AUD/JPY) that ignores the quote leg: USD/JPY P&L would always read zero, AUD/JPY
    would miss the JPY move on the whole notional. The daily loss limit would be blind there."""
    out = []
    for sym, ins in app.instruments.items():
        if ins.quote_ccy == app.base_currency:
            continue
        fx = app.feeds.fx.get(ins.quote_ccy)
        if fx is None or (fx.fixed_rate is None and fx.max_deviation_pct > PEG_MAX_DEVIATION_PCT):
            out.append(f"{sym} (quoted in {ins.quote_ccy})")
    return sorted(out)


class StartupError(RuntimeError):
    """Refused to start: config/env is unsafe or incomplete. Nothing was placed."""


def preflight(app: AppConfig, broker: BrokerKind, *, confirm_live: bool) -> None:
    """Safety checks before anything is built. Raises StartupError."""
    if app.risk.kill_switch_file is None:
        raise StartupError("risk.kill_switch_file must be set so the kill switch is reachable "
                           "from outside the process (python -m fluyt kill)")
    untracked = untracked_quote_pnl(app)
    if untracked:
        raise StartupError("risk gate cannot track P&L of instruments quoted in a floating foreign "
                           f"currency: {', '.join(untracked)}. Remove them from instruments for live/paper "
                           "runs (backtests are fine)")
    if app.is_live:
        if broker is BrokerKind.SIM:
            raise StartupError("live config needs a real broker (--broker binance|oanda)")
        if not confirm_live:
            raise StartupError("config is LIVE (real money). Pass --confirm-live to start.")
    if broker is BrokerKind.BINANCE:
        if app.binance is None:
            raise StartupError("--broker binance needs a `binance:` section in the config")
        if not any(i.venue == "binance" for i in app.instruments.values()):
            raise StartupError("--broker binance needs at least one instrument with venue: binance")
    if broker is BrokerKind.OANDA:
        if app.oanda is None:
            raise StartupError("--broker oanda needs an `oanda:` section in the config")
        if not any(i.venue == "oanda" for i in app.instruments.values()):
            raise StartupError("--broker oanda needs at least one instrument with venue: oanda")
    venues = {i.venue for i in app.instruments.values()}
    if broker is not BrokerKind.SIM and venues - {broker.value}:
        raise StartupError(f"--broker {broker.value} cannot trade instruments on {sorted(venues - {broker.value})}; "
                           "use one venue per config")


def missing_env(app: AppConfig, broker: BrokerKind, env: Mapping[str, str]) -> list[str]:
    """Names (never values) of required env vars that are not set."""
    from fluyt.brokers.binance.adapter import ENV_LIVE, ENV_TESTNET
    from fluyt.oanda import env_names as oanda_env_names
    need: list[str] = []
    if broker is BrokerKind.BINANCE:
        need += ENV_LIVE if app.is_live else ENV_TESTNET
    if broker is BrokerKind.OANDA or any(i.venue == "oanda" for i in app.instruments.values()):
        need += oanda_env_names(app.is_live)  # the OANDA price stream needs the token too
    return [n for n in dict.fromkeys(need) if not env.get(n, "").strip()]


class Runtime:
    """Wiring only. Build (sync, no I/O) -> await start() -> ... -> await shutdown()."""

    def __init__(self, app: AppConfig, broker: BrokerKind = BrokerKind.SIM, *,
                 env: Mapping[str, str] | None = None, confirm_live: bool = False,
                 feed_connect: Callable[..., Any] | None = None,
                 alert_sinks: list[AlertSink] | None = None,
                 broker_kw: dict[str, Any] | None = None,
                 clock: Callable[[], float] = time.time) -> None:
        preflight(app, broker, confirm_live=confirm_live)
        env = os.environ if env is None else env
        self.app, self.broker_kind, self._clock = app, broker, clock
        self.kill = KillSwitch(app.risk.kill_switch_file)
        self.gate = RiskGate(app.risk, self.kill)
        # Feeds and monitoring need each other: the monitor reads feed health, feeds emit events
        # to the monitor. The forwarder is bound before any feed task starts.
        self.monitor: Monitor | None = None
        if miss := missing_env(app, broker, env):
            raise StartupError(f"missing env vars: {', '.join(miss)}")
        self.feeds = FeedManager(app, self.gate, on_event=self._feed_event, clock=clock, env=env,
                                 **({"connect": feed_connect} if feed_connect else {}))
        try:
            self.monitor, self.sink = build_monitoring(
                app, self.gate, self.feeds.book, feed_health=self.feeds.health, env=env,
                sinks=alert_sinks, clock=clock)
        except ValueError as e:  # e.g. telegram sink configured but its env vars are missing
            raise StartupError(f"monitoring: {e}") from None
        self.broker: Broker = self._build_broker(env, broker_kw or {})
        self.executor = OrderExecutor.from_config(app, self.gate, self.broker, self.feeds.book,
                                                  self.kill, self.sink)
        self._exec_task: asyncio.Task[None] | None = None
        self._started = False
        self._closed = False

    def _feed_event(self, ev: FeedEvent) -> None:
        if self.monitor is not None:
            self.monitor.on_feed_event(ev)

    def _build_broker(self, env: Mapping[str, str], kw: dict[str, Any]) -> Broker:
        if self.broker_kind is BrokerKind.SIM:
            return PaperBroker(self.feeds.book)
        try:
            if self.broker_kind is BrokerKind.OANDA:
                return OandaBroker.from_config(self.app, None, self.feeds.fx.to_base, env=env,
                                               emit=self.sink.emit, **kw)
            return BinanceBroker.from_config(self.app, None, self.feeds.fx.to_base, env=env,
                                             emit=self.sink.emit, **kw)
        except RuntimeError as e:  # missing keys / section: refuse cleanly, never echo values
            raise StartupError(str(e)) from None

    @property
    def mode(self) -> str:
        return "LIVE" if self.app.is_live else "PAPER"

    @property
    def venue(self) -> str:
        if self.broker_kind is BrokerKind.SIM:
            return "simulated fills (PaperBroker)"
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
        self._exec_task = asyncio.create_task(self.executor.run(), name="fluyt-executor")
        await asyncio.sleep(0)  # let run() claim the single-consumer slot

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
