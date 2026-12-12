from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from fluyt.execution import ExecutorConfig, LogSink, OrderExecutor, PaperBroker, Quote
from fluyt.execution.broker import BrokerOrderNotFound
from fluyt.models import AssetClass, Fill, Order, OrderType, RiskDecision, Side
from fluyt.risk import KillSwitch

T0 = 1_800_000_000.0


class Clock:
    def __init__(self) -> None:
        self.t = T0

    def __call__(self) -> float:
        return self.t


class Prices:
    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.quotes: dict[str, Quote] = {}

    def set(self, symbol: str, price: str, age: float = 0.0) -> None:
        self.quotes[symbol] = Quote(Decimal(price), self.clock() - age)

    def latest(self, symbol: str) -> Quote | None:
        return self.quotes.get(symbol)


class FakeGate:
    def __init__(self) -> None:
        self.approve = True
        self.halted = False
        self.raise_on_check = False
        self.checked: list[Order] = []
        self.fills: list[Fill] = []
        self.released: list[Order] = []
        self.flatten: list[Order] = []

    def check(self, order: Order, mark_price: Decimal, now: float) -> RiskDecision:
        if self.raise_on_check:
            raise ValueError("boom")
        self.checked.append(order)
        return RiskDecision(self.approve, "ok" if self.approve else "limit", "" if self.approve else "X")

    def on_fill(self, fill: Fill, order_done: bool = True) -> None:
        self.fills.append(fill)

    def on_reject_or_cancel(self, order: Order) -> None:
        self.released.append(order)

    def reset_day(self, now: float, day: str | None = None,
                  sod_unrealized: Decimal | None = None) -> Decimal:
        return sod_unrealized or Decimal(0)

    def flatten_orders(self, now: float) -> list[Order]:
        out, self.flatten = self.flatten, []
        return out


class ScriptBroker:
    """Broker whose submit/get_order behaviour is a script of callables or exceptions."""

    is_live = False

    def __init__(self) -> None:
        self.submit_script: list[Any] = []
        self.get_script: list[Any] = []
        self.submits: list[Order] = []
        self.gets = 0
        self.cancel_alls = 0
        self.inflight = 0
        self.max_inflight = 0
        self.delay = 0.0

    @staticmethod
    def fill_for(o: Order, price: str = "100", qty: Decimal | None = None) -> Fill:
        return Fill(o.client_order_id, o.symbol, o.asset_class, o.side, qty or o.qty,
                    Decimal(price), Decimal("0"), T0)

    async def _run(self, step: Any, o: Order | None) -> Any:
        if isinstance(step, BaseException) or (isinstance(step, type) and issubclass(step, BaseException)):
            raise step
        if step == "hang":
            await asyncio.sleep(3600)
        if callable(step):
            return step(o)
        return step

    async def submit_order(self, order: Order) -> Fill:
        self.submits.append(order)
        self.inflight += 1
        self.max_inflight = max(self.max_inflight, self.inflight)
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
            step = self.submit_script.pop(0) if self.submit_script else (lambda o: self.fill_for(o))
            return await self._run(step, order)
        finally:
            self.inflight -= 1

    async def get_order(self, client_order_id: str) -> Fill | None:
        self.gets += 1
        step = self.get_script.pop(0) if self.get_script else BrokerOrderNotFound(client_order_id)
        return await self._run(step, None)

    async def cancel_all(self) -> None:
        self.cancel_alls += 1


_n = 0


def mk_order(clock: Clock, *, cid: str | None = None, symbol: str = "XAUUSD", side: Side = Side.BUY,
             qty: str = "1", tick_age: float = 0.0, otype: OrderType = OrderType.MARKET,
             limit: str | None = None) -> Order:
    global _n
    _n += 1
    return Order(cid or f"o{_n}", symbol, AssetClass.COMMODITY, side, Decimal(qty), otype,
                 Decimal(limit) if limit else None, "test", clock() - tick_age, clock())


class Harness:
    def __init__(self, tmp: Path, broker: Any = None, flatten_on_daily_loss: bool = False,
                 **cfg: Any) -> None:
        base = dict(broker_timeout_s=0.05, broker_retries=2, backoff_base_s=0.001,
                    backoff_max_s=0.002, kill_poll_s=0.002, log_path=str(tmp / "exec.jsonl"))
        base.update(cfg)
        self.cfg = ExecutorConfig(**base)
        self.flatten_on_daily_loss = flatten_on_daily_loss
        self.clock = Clock()
        self.prices = Prices(self.clock)
        self.prices.set("XAUUSD", "100")
        self.gate = FakeGate()
        self.broker = broker if broker is not None else ScriptBroker()
        self.kill = KillSwitch()
        self.sink = LogSink(self.cfg.log_path)
        self.ex = self.make_executor()

    def make_executor(self, **kw: Any) -> OrderExecutor:
        return OrderExecutor(self.cfg, self.gate, self.broker, self.prices, self.kill, self.sink,
                             flatten_on_daily_loss=self.flatten_on_daily_loss, clock=self.clock, **kw)

    def order(self, **kw: Any) -> Order:
        return mk_order(self.clock, **kw)

    async def run(self, body: Callable[[Harness], Awaitable[None]]) -> None:
        self.sink.start()
        task = asyncio.create_task(self.ex.run())
        try:
            await body(self)
        finally:
            await self.ex.stop()
            await asyncio.wait_for(task, 5)
            await self.sink.close()


@pytest.fixture
def harness(tmp_path: Path) -> Callable[..., Harness]:
    return lambda **kw: Harness(tmp_path, **kw)


@pytest.fixture
def paper_harness(tmp_path: Path) -> Callable[..., Harness]:
    def make(**kw: Any) -> Harness:
        h = Harness(tmp_path, **kw)
        h.broker = PaperBroker(h.prices)
        h.ex = h.make_executor()
        return h
    return make
