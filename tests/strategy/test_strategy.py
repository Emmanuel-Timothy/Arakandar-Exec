from __future__ import annotations

import asyncio
import functools
import pickle
import re
from decimal import Decimal

import pytest

from fluyt.execution.executor import ExecStatus, ExecutionReport
from fluyt.feeds.book import Tick
from fluyt.models import AssetClass, Fill, Order, Position, Side
from fluyt.strategy import (
    Bar, BarBuilder, OrderFactory, OrderIntent, PortfolioView, StrategyError, StrategyHost,
)
from fluyt.strategy.runner import StrategyRunner
from tests.fixtures.config import T0, app_config, bars
from tests.fixtures.strategies import BadReturn, Boom, Counter, ScriptedStrategy, Sleepy

D = Decimal


# ---- BarBuilder ----

def test_bar_builder_ohlc_and_close_on_next_bucket() -> None:
    b = BarBuilder(60)
    assert b.on_tick("X", D(10), T0 + 1) == []
    assert b.on_tick("X", D(12), T0 + 20) == []
    assert b.on_tick("X", D(9), T0 + 40) == []
    assert b.on_tick("X", D(11), T0 + 59.9) == []
    out = b.on_tick("X", D(20), T0 + 61)
    assert out == [Bar("X", T0, T0 + 60, D(10), D(12), D(9), D(11), D(0))]


def test_bar_builder_ignores_bad_and_out_of_order_ticks_and_flushes() -> None:
    b = BarBuilder(60)
    b.on_tick("X", D(10), T0 + 10)
    assert b.on_tick("X", D(99), T0 + 5) == []  # out of order
    assert b.on_tick("X", D(0), T0 + 11) == []
    assert b.on_tick("X", D("NaN"), T0 + 12) == []
    assert b.flush(T0 + 59) == []
    [bar] = b.flush(T0 + 60)
    assert (bar.open, bar.high, bar.close) == (D(10), D(10), D(10))
    assert b.flush(T0 + 1000) == []
    with pytest.raises(ValueError):
        BarBuilder(0)


def test_bar_builder_symbols_are_independent() -> None:
    b = BarBuilder(60)
    b.on_tick("A", D(1), T0)
    b.on_tick("B", D(2), T0)
    [a] = b.on_tick("A", D(3), T0 + 61)
    assert a.symbol == "A" and a.close == D(1)
    assert [x.symbol for x in b.flush(T0 + 121)] == ["A", "B"]


# ---- PortfolioView ----

def test_portfolio_view_is_read_only_and_picklable() -> None:
    src = {"BTCUSD": D(1)}
    v = PortfolioView(T0, src)
    src["BTCUSD"] = D(5)
    assert v.position("BTCUSD") == D(1) and v.position("ETHUSD") == 0
    with pytest.raises(TypeError):
        v.positions["BTCUSD"] = D(2)  # type: ignore[index]
    assert pickle.loads(pickle.dumps(v)) == v


# ---- OrderFactory ----

def test_order_factory_builds_unique_binance_safe_orders() -> None:
    app = app_config()
    f = OrderFactory(app, "momo_v1", clock=lambda: T0 + 99)
    bar = bars("BTCUSD", ["100"])[0]
    o1 = f.build(OrderIntent("BTCUSD", Side.BUY, D("0.5")), bar)
    o2 = f.build(OrderIntent("BTCUSD", Side.SELL, D("0.5")), bar)
    assert o1.client_order_id != o2.client_order_id
    for o in (o1, o2):
        assert re.fullmatch(r"[.A-Za-z0-9:/_-]{1,36}", o.client_order_id)
    assert o1.asset_class is AssetClass.CRYPTO and o1.tick_ts == bar.end_ts and o1.created_ts == T0 + 99
    assert o1.strategy_id == "momo_v1"
    # different runs never collide
    assert OrderFactory(app, "momo_v1").run_id != OrderFactory(app, "momo_v1").run_id


def test_order_factory_rejects_bad_ids_and_unknown_symbols() -> None:
    app = app_config()
    with pytest.raises(ValueError):
        OrderFactory(app, "has space")
    with pytest.raises(ValueError):
        OrderFactory(app, "x" * 11)
    f = OrderFactory(app, "s")
    with pytest.raises(ValueError):
        f.build(OrderIntent("DOGEUSD", Side.BUY, D(1)), bars("BTCUSD", ["1"])[0])


# ---- StrategyHost ----

async def test_inline_host() -> None:
    h = StrategyHost(functools.partial(ScriptedStrategy, {0: (Side.BUY, "1")}), mode="inline")
    await h.start()
    assert h.strategy_id == "script" and h.symbols == ("BTCUSD",)
    b = bars("BTCUSD", ["100", "101"])
    assert await h.on_bar(b[0], PortfolioView(T0)) == [OrderIntent("BTCUSD", Side.BUY, D(1))]
    assert await h.on_bar(b[1], PortfolioView(T0)) == []


@pytest.mark.parametrize("cls", [Boom, BadReturn])
async def test_inline_host_errors(cls: type) -> None:
    h = StrategyHost(cls, mode="inline")
    await h.start()
    with pytest.raises(StrategyError):
        await h.on_bar(bars("BTCUSD", ["1"])[0], PortfolioView(T0))


async def test_process_host_keeps_state_in_worker_and_does_not_block_loop() -> None:
    h = StrategyHost(Counter, mode="process", timeout_s=10)
    await h.start()
    try:
        b = bars("BTCUSD", ["1"])[0]
        assert (await h.on_bar(b, PortfolioView(T0)))[0].qty == 1
        assert (await h.on_bar(b, PortfolioView(T0)))[0].qty == 2
    finally:
        await h.close()


async def test_process_host_timeout_and_error() -> None:
    h = StrategyHost(Sleepy, mode="process", timeout_s=0.5)
    await h.start()
    ticks = 0

    async def heartbeat() -> None:
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0.05)

    hb = asyncio.create_task(heartbeat())
    try:
        with pytest.raises(StrategyError, match="timed out"):
            await h.on_bar(bars("BTCUSD", ["1"])[0], PortfolioView(T0))
        assert ticks >= 5  # the loop kept running while the strategy slept
    finally:
        hb.cancel()
        await h.close()
    h2 = StrategyHost(Boom, mode="process")
    await h2.start()
    try:
        with pytest.raises(StrategyError, match="boom"):
            await h2.on_bar(bars("BTCUSD", ["1"])[0], PortfolioView(T0))
    finally:
        await h2.close()


def test_host_mode_validated() -> None:
    with pytest.raises(ValueError):
        StrategyHost(Counter, mode="thread")  # type: ignore[arg-type]


# ---- StrategyRunner (live loop) ----

class FakeBook:
    def __init__(self) -> None:
        self.q: asyncio.Queue[Tick] = asyncio.Queue()
        self.unsubscribed = False

    def subscribe(self, maxsize: int | None = None) -> asyncio.Queue[Tick]:
        return self.q

    def unsubscribe(self, q: asyncio.Queue[Tick]) -> None:
        self.unsubscribed = True

    def tick(self, price: str, ts: float, symbol: str = "BTCUSD") -> None:
        p = D(price)
        self.q.put_nowait(Tick(symbol, p, p, p, ts))


class FakeExecutor:
    def __init__(self, status: ExecStatus = ExecStatus.FILLED) -> None:
        self.orders: list[Order] = []
        self.status = status

    def submit(self, order: Order) -> asyncio.Future[ExecutionReport]:
        self.orders.append(order)
        fut: asyncio.Future[ExecutionReport] = asyncio.get_running_loop().create_future()
        fill = Fill(order.client_order_id, order.symbol, order.asset_class, order.side, order.qty,
                    D(100), D(0), order.created_ts) if self.status is ExecStatus.FILLED else None
        fut.set_result(ExecutionReport(order, self.status, "", fill))
        return fut


class Positions:
    def __init__(self) -> None:
        self.positions = {"BTCUSD": Position("BTCUSD", AssetClass.CRYPTO, D("0.3"), D(90))}


async def test_runner_ticks_to_orders_through_executor_only() -> None:
    app = app_config()
    strat = ScriptedStrategy({0: (Side.BUY, "0.1")})
    host = StrategyHost(lambda: strat, mode="inline")
    await host.start()
    book, ex = FakeBook(), FakeExecutor()
    now = [T0]
    r = StrategyRunner(host, OrderFactory(app, "script", "r1", clock=lambda: now[0]), ex, book,
                       Positions(), 60, clock=lambda: now[0])
    task = asyncio.create_task(r.run())
    book.tick("100", T0 + 1)
    book.tick("101", T0 + 30)
    book.tick("50", T0 + 5, symbol="ETHUSD")  # not subscribed
    book.tick("102", T0 + 61)  # closes the first bar
    for _ in range(50):
        await asyncio.sleep(0.01)
        if ex.orders:
            break
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert book.unsubscribed
    [o] = ex.orders
    assert (o.symbol, o.side, o.qty, o.tick_ts) == ("BTCUSD", Side.BUY, D("0.1"), T0 + 60)
    assert o.client_order_id == "script-r1-1"
    assert strat.views[0].position("BTCUSD") == D("0.3")
    assert [f.client_order_id for f in strat.fills] == ["script-r1-1"]


async def test_runner_stops_strategy_after_consecutive_errors() -> None:
    app = app_config()
    host = StrategyHost(Boom, mode="inline")
    await host.start()
    ex = FakeExecutor()
    r = StrategyRunner(host, OrderFactory(app, "boom"), ex, FakeBook(), Positions(), 60,
                       max_consecutive_errors=2)
    for b in bars("BTCUSD", ["1", "2", "3"]):
        await r.handle_bar(b)
    assert r.stopped_reason and "boom" in r.stopped_reason
    assert ex.orders == []


async def test_runner_does_not_notify_unfilled() -> None:
    app = app_config()
    strat = ScriptedStrategy({0: (Side.BUY, "1")})
    host = StrategyHost(lambda: strat, mode="inline")
    await host.start()
    ex = FakeExecutor(ExecStatus.REJECTED)
    r = StrategyRunner(host, OrderFactory(app, "script"), ex, FakeBook(), Positions(), 60)
    await r.handle_bar(bars("BTCUSD", ["1"])[0])
    assert len(ex.orders) == 1 and strat.fills == [] and r.reports[0].status is ExecStatus.REJECTED
