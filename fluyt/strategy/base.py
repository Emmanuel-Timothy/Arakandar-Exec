"""Strategy interface shared by live trading and backtests. A strategy runs unchanged in both.

Rules for implementations:
- Sync, deterministic, no I/O, never reads the wall clock (time comes from the bar).
- Picklable (StrategyHost may run it in a separate process), state kept on the instance.
- Never places orders: it returns OrderIntents; OrderFactory turns them into Orders and the ONE
  executor (risk gate first) decides. A strategy cannot bypass the order path.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from types import MappingProxyType

from fluyt.models import Fill, OrderType, Side

ZERO = Decimal(0)


@dataclass(frozen=True, slots=True)
class Bar:
    """OHLCV over [start_ts, end_ts), prices per unit in account base currency, volume in base_asset."""

    symbol: str  # internal symbol
    start_ts: float
    end_ts: float  # the strategy sees the bar at end_ts (bar close)
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal = ZERO


@dataclass(frozen=True, slots=True)
class OrderIntent:
    symbol: str
    side: Side
    qty: Decimal  # > 0, base_asset units
    order_type: OrderType = OrderType.MARKET
    limit_price: Decimal | None = None  # base currency; MARKET only until the adapter converts FX
    tag: str = ""  # free text for logs/analysis


@dataclass(frozen=True, slots=True)
class PortfolioView:
    """Read-only snapshot handed to a strategy. Live: built from the risk gate's positions."""

    ts: float
    positions: Mapping[str, Decimal] = field(default_factory=dict)  # signed qty, + long

    def __post_init__(self) -> None:
        object.__setattr__(self, "positions", MappingProxyType(dict(self.positions)))

    def __reduce__(self):  # MappingProxyType does not pickle; rebuild from a dict
        return (PortfolioView, (self.ts, dict(self.positions)))

    def position(self, symbol: str) -> Decimal:
        return self.positions.get(symbol, ZERO)


class Strategy(ABC):
    strategy_id: str  # short: [A-Za-z0-9_-], used in client_order_id
    symbols: tuple[str, ...]  # internal symbols whose bars this strategy receives

    @abstractmethod
    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        """Called at bar close for each subscribed symbol. Return orders to request (may be [])."""

    def on_fill(self, fill: Fill) -> None:  # noqa: B027 - optional hook
        """Called after a fill of one of this strategy's orders."""

    def warm_up(self, bars: Sequence[Bar]) -> None:  # noqa: B027 - optional hook
        """Live only, before the first live bar: completed historical bars (oldest first) so
        indicators start primed. Must update state only; it can place no orders. Default: ignore."""
