"""Test-fixture strategies. NOT trading strategies: they exist to drive the engine deterministically."""
from __future__ import annotations

import time
from decimal import Decimal

from fluyt.models import Fill, Side
from fluyt.strategy import Bar, OrderIntent, PortfolioView, Strategy


class ScriptedStrategy(Strategy):
    """Emits a fixed intent on given bar indexes (per symbol): {index: (side, qty)}."""

    strategy_id = "script"

    def __init__(self, script: dict[int, tuple[Side, str]], symbols: tuple[str, ...] = ("BTCUSD",)) -> None:
        self.symbols = symbols
        self.script = script
        self.n: dict[str, int] = {}
        self.fills: list[Fill] = []
        self.views: list[PortfolioView] = []

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        i = self.n.get(bar.symbol, 0)
        self.n[bar.symbol] = i + 1
        self.views.append(view)
        step = self.script.get(i)
        return [OrderIntent(bar.symbol, step[0], Decimal(step[1]))] if step else []

    def on_fill(self, fill: Fill) -> None:
        self.fills.append(fill)


class BuyAndHold(Strategy):
    """Buys `qty` on the first bar, then holds."""

    strategy_id = "bh"
    symbols = ("BTCUSD",)

    def __init__(self, qty: str = "0.01") -> None:
        self.qty = Decimal(qty)
        self.done = False

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        if self.done:
            return []
        self.done = True
        return [OrderIntent(bar.symbol, Side.BUY, self.qty)]


class Counter(Strategy):
    """Buys on every bar; counts calls (to prove state lives in the worker)."""

    strategy_id = "count"
    symbols = ("BTCUSD",)

    def __init__(self) -> None:
        self.calls = 0

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        self.calls += 1
        return [OrderIntent(bar.symbol, Side.BUY, Decimal(self.calls))]


class Boom(Strategy):
    strategy_id = "boom"
    symbols = ("BTCUSD",)

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        raise RuntimeError("boom")


class Sleepy(Strategy):
    strategy_id = "sleepy"
    symbols = ("BTCUSD",)

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        time.sleep(3)
        return []


class BadReturn(Strategy):
    strategy_id = "bad"
    symbols = ("BTCUSD",)

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        return ["buy"]  # type: ignore[list-item]
