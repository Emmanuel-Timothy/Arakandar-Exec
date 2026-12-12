"""Broker protocol and the timeout/retry/backoff wrapper every broker call goes through."""
from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Protocol, TypeVar

from fluyt.models import Fill, Order

T = TypeVar("T")


class BrokerError(Exception):
    """Definitive failure: the broker rejected the request. Never retried."""


class TransientBrokerError(BrokerError):
    """Request definitely NOT accepted (e.g. connection refused, 429, 503). Safe to retry."""


class BrokerOrderNotFound(BrokerError):
    """get_order: broker has no record of this client_order_id."""


class Broker(Protocol):
    @property
    def is_live(self) -> bool: ...

    async def submit_order(self, order: Order) -> Fill:
        """Submit and return the fill. Must use order.client_order_id as the broker idempotency key."""
        ...

    async def get_order(self, client_order_id: str) -> Fill | None:
        """Fill if filled, None if known but not (yet) filled. BrokerOrderNotFound if unknown."""
        ...

    async def cancel_all(self) -> None: ...


class BalanceSource(Protocol):
    """Optional broker capability: account holdings, used to verify the risk gate's positions."""

    def balance_asset(self, symbol: str) -> str | None:
        """Asset backing a position in this internal symbol, or None if not this broker's."""
        ...

    async def get_balances(self) -> dict[str, Decimal]:
        """Total holding per asset (free + locked)."""
        ...


class PositionSource(Protocol):
    """Optional capability of margin/CFD brokers: signed net position per internal symbol
    (+ long, - short). The reconciler then checks positions two-sided."""

    def position_symbols(self) -> list[str]: ...

    async def get_positions(self) -> dict[str, Decimal]: ...


@dataclass(frozen=True, slots=True)
class MarginState:
    """Margin account snapshot, all in account base currency. liquidation: internal symbol ->
    liquidation price, only for open positions the broker reports one for."""

    equity: Decimal
    ts: float
    liquidation: dict[str, Decimal] = field(default_factory=dict)


class MarginSource(Protocol):
    """Optional capability of leveraged brokers (e.g. Binance USD-M futures): account equity and
    liquidation prices, fed to the risk gate's margin checks by the reconciler."""

    async def get_margin_state(self) -> MarginState: ...


async def call_with_retry(
    fn: Callable[[], Awaitable[T]],
    *,
    timeout: float,
    retries: int,
    backoff_base: float,
    backoff_max: float,
    retry_on_timeout: bool,
) -> T:
    """Run fn with a per-attempt timeout. Retries TransientBrokerError (and timeouts only if
    retry_on_timeout) with jittered exponential backoff. Re-raises the last error."""
    attempt = 0
    while True:
        try:
            return await asyncio.wait_for(fn(), timeout)
        except TransientBrokerError:
            if attempt >= retries:
                raise
        except TimeoutError:
            if not retry_on_timeout or attempt >= retries:
                raise
        delay = min(backoff_max, backoff_base * (2**attempt)) * (0.5 + random.random() / 2)
        attempt += 1
        await asyncio.sleep(delay)
