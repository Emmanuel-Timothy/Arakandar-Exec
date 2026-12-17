"""Shared order-path types used by strategy, executor and risk gate.

Quantities and prices are Decimal. Timestamps are float epoch seconds (UTC).
Prices handed to the risk gate are per unit in the ACCOUNT BASE CURRENCY:
convert FX-quoted instruments before handing them over.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum


class Side(StrEnum):
    BUY = "buy"
    SELL = "sell"

    @property
    def sign(self) -> int:
        return 1 if self is Side.BUY else -1


class AssetClass(StrEnum):
    STOCK = "stock"
    FX = "fx"
    CRYPTO = "crypto"
    COMMODITY = "commodity"


class OrderType(StrEnum):
    MARKET = "market"
    LIMIT = "limit"


class TradingMode(StrEnum):
    PAPER = "paper"
    LIVE = "live"


@dataclass(frozen=True, slots=True)
class Order:
    client_order_id: str
    symbol: str
    asset_class: AssetClass
    side: Side
    qty: Decimal  # > 0
    order_type: OrderType
    limit_price: Decimal | None
    strategy_id: str
    tick_ts: float  # epoch secs of the market tick the signal used
    created_ts: float
    # Exit only: the risk gate rejects it unless it shrinks the position, and margin brokers send
    # it with the venue's reduce-only flag, so it can never open the opposite side (e.g. after the
    # exchange liquidated the position the bot still thinks it holds).
    reduce_only: bool = False


@dataclass(frozen=True, slots=True)
class Fill:
    client_order_id: str
    symbol: str
    asset_class: AssetClass
    side: Side
    qty: Decimal
    price: Decimal
    fee: Decimal
    ts: float
    # Fill price in the instrument's QUOTE currency (e.g. JPY for AUD/JPY). Required by the risk gate
    # for symbols whose P&L it tracks in the quote currency; price = quote_price x quote->base rate.
    quote_price: Decimal | None = None


@dataclass(slots=True)
class Position:
    symbol: str
    asset_class: AssetClass
    qty: Decimal = Decimal(0)  # signed: + long, - short
    avg_price: Decimal = Decimal(0)


@dataclass(frozen=True, slots=True)
class RiskDecision:
    approved: bool
    reason: str = ""
    code: str = ""  # machine-readable reject code, "" when approved

    def __bool__(self) -> bool:
        return self.approved


@dataclass(frozen=True, slots=True)
class AccountState:
    """Broker account snapshot in account (= base) currency, read off the order path."""

    equity: Decimal  # balance + unrealized P&L (MT5 equity, OANDA NAV)
    margin_used: Decimal  # 0 when flat
    ts: float
    # equity / margin_used x 100; None when no margin is used (flat) or the broker does not say.
    margin_level_pct: Decimal | None = None
    stop_out_level_pct: Decimal | None = None  # broker closes positions at this margin level
