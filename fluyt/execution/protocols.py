"""Interfaces the executor depends on. Structural, so the real risk gate plugs in unchanged."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from fluyt.models import Fill, Order, RiskDecision


@dataclass(frozen=True, slots=True)
class Quote:
    price: Decimal
    ts: float  # epoch secs of the tick
    quote_price: Decimal | None = None  # same tick in the instrument's quote currency


class PriceSource(Protocol):
    def latest(self, symbol: str) -> Quote | None: ...


class KillSwitch(Protocol):
    """fluyt.risk.KillSwitch satisfies this. is_tripped may also read a sentinel file."""

    @property
    def is_tripped(self) -> bool: ...

    @property
    def reason(self) -> str | None: ...

    def trip(self, reason: str) -> None: ...


class RiskGate(Protocol):
    """Sync, no I/O. The executor is the only caller, from one task, so no locking needed."""

    @property
    def halted(self) -> bool: ...

    def check(self, order: Order, mark_price: Decimal, now: float) -> RiskDecision: ...

    def on_fill(self, fill: Fill, order_done: bool = True) -> None: ...

    def on_reject_or_cancel(self, order: Order) -> None: ...

    def flatten_orders(self, now: float) -> list[Order]: ...

    def reset_day(self, now: float, day: str | None = None,
                  sod_unrealized: Decimal | None = None) -> Decimal: ...
