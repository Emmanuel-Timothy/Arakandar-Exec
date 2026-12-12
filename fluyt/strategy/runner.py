"""Live strategy loop: PriceBook ticks -> bars -> strategy (via StrategyHost) -> OrderFactory ->
executor.submit. ORDER PATH: this only calls executor.submit(), the single entry point; the
executor runs the risk gate on every order. A failing strategy produces no orders and is stopped
after max_consecutive_errors."""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Mapping
from typing import Protocol

from fluyt.execution.executor import ExecStatus, ExecutionReport
from fluyt.feeds.book import Tick
from fluyt.models import Order, Position
from fluyt.strategy.bars import BarBuilder
from fluyt.strategy.base import Bar, PortfolioView
from fluyt.strategy.host import StrategyError, StrategyHost
from fluyt.strategy.orders import OrderFactory

log = logging.getLogger(__name__)


class Submitter(Protocol):
    def submit(self, order: Order) -> asyncio.Future[ExecutionReport]: ...


class TickSource(Protocol):
    def subscribe(self, maxsize: int | None = None) -> asyncio.Queue[Tick]: ...

    def unsubscribe(self, q: asyncio.Queue[Tick]) -> None: ...


class PositionSource(Protocol):
    positions: Mapping[str, Position]


class StrategyRunner:
    def __init__(self, host: StrategyHost, factory: OrderFactory, executor: Submitter,
                 ticks: TickSource, positions: PositionSource, interval_s: float, *,
                 max_consecutive_errors: int = 3, clock: Callable[[], float] = time.time) -> None:
        self.host, self.factory, self.executor = host, factory, executor
        self._ticks, self._positions, self._clock = ticks, positions, clock
        self.builder = BarBuilder(interval_s)
        self.max_errors = max_consecutive_errors
        self._errors = 0
        self.stopped_reason: str | None = None
        self.reports: list[ExecutionReport] = []  # recent, for inspection; bounded
        self._symbols: set[str] = set()

    async def run(self) -> None:
        """Host must be started. Returns when the strategy is stopped for errors."""
        self._symbols = set(self.host.symbols)
        q = self._ticks.subscribe()
        # Short poll: a bar closed by flush() carries tick_ts=end_ts, and the risk gate rejects
        # orders whose tick is older than max_tick_age_s (2s for crypto).
        poll = min(0.25, self.builder.interval_s / 2)
        try:
            while self.stopped_reason is None:
                try:
                    tick = await asyncio.wait_for(q.get(), poll)
                    bars = self.builder.on_tick(tick.symbol, tick.price, tick.ts) \
                        if tick.symbol in self._symbols else []
                except TimeoutError:
                    bars = []
                bars += self.builder.flush(self._clock())
                for bar in bars:
                    await self.handle_bar(bar)
        finally:
            self._ticks.unsubscribe(q)

    def view(self, ts: float) -> PortfolioView:
        return PortfolioView(ts, {s: p.qty for s, p in self._positions.positions.items() if p.qty})

    async def handle_bar(self, bar: Bar) -> None:
        if self.stopped_reason is not None:
            return
        try:
            intents = await self.host.on_bar(bar, self.view(bar.end_ts))
        except StrategyError as e:
            self._error(f"{bar.symbol} bar {bar.end_ts}: {e}")
            return
        self._errors = 0
        for intent in intents:
            try:
                order = self.factory.build(intent, bar)
            except ValueError as e:
                log.error("strategy %s bad intent %r: %s", self.host.strategy_id, intent, e)
                continue
            report = await self.executor.submit(order)
            self._record(report)
            if report.status is ExecStatus.FILLED and report.fill is not None:
                try:
                    await self.host.on_fill(report.fill)
                except StrategyError as e:
                    self._error(f"on_fill: {e}")
            elif report.status is not ExecStatus.FILLED:
                log.warning("strategy %s order %s %s: %s", self.host.strategy_id,
                            order.client_order_id, report.status, report.reason)

    def _record(self, r: ExecutionReport) -> None:
        self.reports.append(r)
        if len(self.reports) > 1000:
            del self.reports[:500]

    def _error(self, msg: str) -> None:
        self._errors += 1
        log.error("strategy %s error (%d/%d): %s", self.host.strategy_id, self._errors,
                  self.max_errors, msg)
        if self._errors >= self.max_errors:
            self.stopped_reason = msg


