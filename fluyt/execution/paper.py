"""Paper broker: fills immediately at the latest quote (+slippage, +fee). IOC semantics."""
from __future__ import annotations

from decimal import Decimal

from fluyt.execution.broker import BrokerError, BrokerOrderNotFound
from fluyt.execution.protocols import PriceSource
from fluyt.models import Fill, Order, OrderType, Side

_BPS = Decimal("0.0001")


class PaperBroker:
    is_live = False

    def __init__(self, prices: PriceSource, slippage_bps: Decimal = Decimal("1"),
                 fee_bps: Decimal = Decimal("1")) -> None:
        self._prices = prices
        self._slip = slippage_bps * _BPS
        self._fee = fee_bps * _BPS
        self._fills: dict[str, Fill] = {}

    async def submit_order(self, order: Order) -> Fill:
        if order.client_order_id in self._fills:  # idempotent on client_order_id
            return self._fills[order.client_order_id]
        q = self._prices.latest(order.symbol)
        if q is None or q.price <= 0:
            raise BrokerError(f"no price for {order.symbol}")
        px = q.price * (1 + self._slip) if order.side is Side.BUY else q.price * (1 - self._slip)
        if order.order_type is OrderType.LIMIT:
            assert order.limit_price is not None
            if (order.side is Side.BUY and px > order.limit_price) or (
                order.side is Side.SELL and px < order.limit_price
            ):
                raise BrokerError("limit not marketable (IOC)")
        qpx = None if q.quote_price is None else q.quote_price * px / q.price  # same slippage
        fill = Fill(order.client_order_id, order.symbol, order.asset_class, order.side, order.qty,
                    px, abs(px * order.qty * self._fee), q.ts, qpx)
        self._fills[order.client_order_id] = fill
        return fill

    async def get_order(self, client_order_id: str) -> Fill | None:
        try:
            return self._fills[client_order_id]
        except KeyError:
            raise BrokerOrderNotFound(client_order_id) from None

    async def cancel_all(self) -> None:
        return None  # IOC: nothing ever rests
