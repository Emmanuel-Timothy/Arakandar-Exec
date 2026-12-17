"""Backtest engine: historical bars -> strategy -> OrderFactory -> the REAL OrderExecutor -> the
REAL RiskGate -> SimBroker. Same strategy object and order path as live; only the broker, the
clock and the price source are simulated.

Event order per timestamp: day rollover (gate.reset_day), marks for every bar closing now
(price source + gate.update_price), simulated account equity (gate.update_account), daily-loss flatten if configured, then each bar goes to the
strategy and its orders are submitted and awaited one by one.

Heavy: runs synchronously on its own event loop. From a live process use run_backtest_in_process
so the trading loop is never blocked."""
from __future__ import annotations

import asyncio
import heapq
import multiprocessing as mp
from collections import Counter
from collections.abc import Mapping
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from itertools import groupby
from typing import TYPE_CHECKING, Any

from fluyt.backtest.broker import SimBroker
from fluyt.backtest.config import BacktestConfig
from fluyt.backtest.metrics import Metrics, compute
from fluyt.execution.executor import ExecStatus, ExecutionReport, OrderExecutor
from fluyt.execution.protocols import Quote
from fluyt.models import AccountState, Fill, Order, RiskDecision
from fluyt.news.calendar import EventCalendar, build_calendar, load_csv
from fluyt.risk.gate import RiskGate
from fluyt.risk.kill_switch import KillSwitch
from fluyt.strategy.base import Bar, PortfolioView
from fluyt.strategy.host import StrategyError, StrategyFactory, StrategyHost
from fluyt.strategy.orders import OrderFactory

if TYPE_CHECKING:
    from fluyt.config import AppConfig


class SimClock:
    def __init__(self, t: float = 0.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


class SimPrices:
    """PriceSource: last bar close per symbol, stamped at the bar's end."""

    def __init__(self) -> None:
        self.quotes: dict[str, Quote] = {}

    def latest(self, symbol: str) -> Quote | None:
        return self.quotes.get(symbol)


class NullSink:
    """Executor event sink for backtests: counts events, writes nothing."""

    def __init__(self) -> None:
        self.counts: Counter[str] = Counter()

    def emit(self, event: str, **_: Any) -> None:
        self.counts[event] += 1


class RecordingGate:
    """Delegates every call to the real RiskGate; remembers reject codes for the report."""

    def __init__(self, gate: RiskGate) -> None:
        self.gate = gate
        self.codes: dict[str, str] = {}

    @property
    def halted(self) -> bool:
        return self.gate.halted

    def check(self, order: Order, mark_price: Decimal, now: float) -> RiskDecision:
        d = self.gate.check(order, mark_price, now)
        if not d.approved:
            self.codes[order.client_order_id] = d.code
        return d

    def on_fill(self, fill: Fill, order_done: bool = True) -> None:
        self.gate.on_fill(fill, order_done)

    def on_reject_or_cancel(self, order: Order) -> None:
        self.gate.on_reject_or_cancel(order)

    def flatten_orders(self, now: float) -> list[Order]:
        return self.gate.flatten_orders(now)


@dataclass
class BacktestResult:
    metrics: Metrics
    equity_ts: list[float]
    equity: list[float]
    fills: list[Fill]
    reports: list[ExecutionReport]
    halted: str | None = None  # kill switch / strategy failure that ended the run early
    daily_loss_halts: int = 0
    events: dict[str, int] = field(default_factory=dict)
    funding_paid: Decimal = Decimal(0)  # backtest.funding_bps_per_8h, already inside equity


def _day(end_ts: float) -> int:
    """UTC day a bar belongs to: a bar closing exactly at 00:00 is the previous day's last bar."""
    return int((end_ts - 1e-6) // 86400)


def _reason_key(r: ExecutionReport, codes: Mapping[str, str]) -> str:
    code = codes.get(r.order.client_order_id)
    if code:
        return f"risk:{code}"
    parts = r.reason.split(": ")
    if parts[0] == "broker rejected" and len(parts) > 1:
        return f"broker:{parts[1]}"
    return parts[0]


def backtest_calendar(app: AppConfig) -> EventCalendar | None:
    """news.files only (no network in a backtest); staleness is not checked."""
    if not app.news.enabled or not app.news.files:
        return None
    cal = build_calendar(app.news, app.instruments,
                         {s: v.asset_class for s, v in app.risk.symbols.items()}, check_stale=False)
    events = []
    for p in app.news.files:
        events += load_csv(p)
    cal.set_events(events)
    return cal


async def run_backtest(app: AppConfig, strategy: StrategyFactory, bars: Mapping[str, list[Bar]], *,
                       run_id: str = "bt") -> BacktestResult:
    cfg: BacktestConfig = app.backtest
    clock = SimClock()
    prices = SimPrices()
    kill = KillSwitch(None)  # never the live sentinel file
    gate = RiskGate(app.risk, kill, blackout=backtest_calendar(app))
    rgate = RecordingGate(gate)
    broker = SimBroker(bars, cfg, clock)
    sink = NullSink()
    # Daily-loss flatten is driven by the engine at bar granularity (deterministic), so the
    # executor's own flatten is off; the kill watcher is parked (a trip ends the run instead).
    ex_cfg = app.executor.model_copy(update={"kill_poll_s": 3600.0})
    executor = OrderExecutor(ex_cfg, rgate, broker, prices, kill, sink,  # type: ignore[arg-type]
                             live=False, flatten_on_daily_loss=False, clock=clock)
    host = StrategyHost(strategy, mode="inline")
    await host.start()
    factory = OrderFactory(app, host.strategy_id, run_id, clock=clock)
    wanted = set(host.symbols)
    missing = wanted - set(bars)
    if missing:
        raise ValueError(f"no bars for strategy symbols {sorted(missing)}")

    reports: list[ExecutionReport] = []
    equity_ts: list[float] = []
    equity: list[float] = []
    daily: list[float] = [float(cfg.initial_cash)]
    marks: dict[str, Decimal] = {}
    halted: str | None = None
    halt_flattened = False
    halts = 0
    day: int | None = None
    n_fills_seen = 0
    last_ts: float | None = None

    run_task = asyncio.create_task(executor.run(), name="bt-executor")

    async def submit(o: Order) -> ExecutionReport:
        r = await executor.submit(o)
        reports.append(r)
        return r

    async def notify_fills() -> None:
        nonlocal n_fills_seen
        new, n_fills_seen = broker.fills[n_fills_seen:], len(broker.fills)
        for f in new:
            if not f.client_order_id.startswith("flatten-"):
                await host.on_fill(f)

    stream = heapq.merge(*(bars[s] for s in sorted(wanted)), key=lambda b: (b.end_ts, b.symbol))
    try:
        for ts, group_it in groupby(stream, key=lambda b: b.end_ts):
            group = list(group_it)
            clock.t = ts
            if last_ts is not None:
                broker.accrue_funding(marks, ts - last_ts)  # positions held since the last step
            last_ts = ts
            d = _day(ts)
            if day is not None and d != day:
                daily.append(float(broker.equity(marks)))
                gate.reset_day(ts)
            day = d
            for b in group:
                prices.quotes[b.symbol] = Quote(b.close, b.end_ts)
                marks[b.symbol] = b.close
                gate.update_price(b.symbol, b.close, b.end_ts)
            # The simulated account's equity, like the live reconciler's broker snapshot (risk.leverage).
            gate.update_account(AccountState(broker.equity(marks), Decimal(0), ts))
            if gate.halted:
                if gate.daily_loss_hit and not halt_flattened:
                    halts += 1
                    halt_flattened = True
                    if app.risk.flatten_on_daily_loss:
                        for r in await asyncio.gather(*executor.request_flatten("daily loss limit")):
                            reports.append(r)
            else:
                halt_flattened = False
            if kill.is_tripped:
                halted = f"kill switch: {kill.reason}"
                break
            for b in group:
                view = PortfolioView(ts, {s: p.qty for s, p in gate.positions.items() if p.qty})
                try:
                    intents = await host.on_bar(b, view)
                except StrategyError as e:
                    halted = f"strategy error: {e}"
                    break
                for it in intents:
                    await submit(factory.build(it, b))
                    await notify_fills()
            if halted:
                break
            equity_ts.append(ts)
            equity.append(float(broker.equity(marks)))
    finally:
        await executor.stop()
        await run_task
        await host.close()
    daily.append(float(broker.equity(marks)))

    rejects: Counter[str] = Counter(_reason_key(r, rgate.codes) for r in reports
                                    if r.status is not ExecStatus.FILLED)
    metrics = compute(
        cfg.initial_cash, broker.equity(marks), equity or [float(cfg.initial_cash)], daily,
        orders=len(reports), fills=len(broker.fills),
        partial_fills=sum(1 for r in reports if r.fill is not None and r.fill.qty < r.order.qty),
        rejects=rejects, fees=broker.fees_paid, turnover=broker.turnover, trade_pnls=broker.trade_pnls,
        annualization_days=cfg.annualization_days)
    return BacktestResult(metrics, equity_ts, equity, list(broker.fills), reports, halted, halts,
                          dict(sink.counts), broker.funding_paid)


def run_backtest_sync(app: AppConfig, strategy: StrategyFactory, bars: Mapping[str, list[Bar]],
                      run_id: str = "bt") -> BacktestResult:
    return asyncio.run(run_backtest(app, strategy, bars, run_id=run_id))


async def run_backtest_in_process(app: AppConfig, strategy: StrategyFactory,
                                  bars: Mapping[str, list[Bar]], run_id: str = "bt") -> BacktestResult:
    """Run in a separate process (spawn) so the calling event loop is never blocked."""
    loop = asyncio.get_running_loop()
    with ProcessPoolExecutor(1, mp_context=mp.get_context("spawn")) as pool:
        return await loop.run_in_executor(pool, run_backtest_sync, app, strategy, dict(bars), run_id)


def utc(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).isoformat()
