"""MANUAL TEST ORDERS. Not a strategy. For proving the wiring end to end on paper/testnet.

ORDER PATH: builds an Order and hands it to OrderExecutor.submit like any other producer, so the
kill switch, stale-price, duplicate and risk-gate checks all apply. Extra limits here:
- refused when the config is live (real money);
- notional capped at max_notional (default 25 in base currency), on top of the risk gate;
- LIMIT IOC at mark +/- slippage_pct (max 2%), so it can never fill far from the feed price.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from fluyt.config import AppConfig
from fluyt.execution import ExecutionReport, OrderExecutor, PriceSource
from fluyt.models import Order, OrderType, Side

STRATEGY_ID = "manual-test"
DEFAULT_MAX_NOTIONAL = Decimal("25")
DEFAULT_SLIPPAGE_PCT = Decimal("0.5")
MAX_SLIPPAGE_PCT = Decimal("2")


class ManualOrderError(ValueError):
    """The test order was refused before reaching the executor."""


@dataclass(frozen=True, slots=True)
class ManualOrderSpec:
    symbol: str
    side: Side
    qty: Decimal

    @classmethod
    def parse(cls, text: str) -> ManualOrderSpec:
        """"SYMBOL:SIDE:QTY", e.g. "BTCUSD:buy:0.0002" (qty in base asset units)."""
        parts = text.split(":")
        if len(parts) != 3:
            raise ManualOrderError(f"test order must be SYMBOL:SIDE:QTY, got {text!r}")
        sym, side, qty = (p.strip() for p in parts)
        try:
            s = Side(side.lower())
        except ValueError:
            raise ManualOrderError(f"side must be buy or sell, got {side!r}") from None
        try:
            q = Decimal(qty)
        except InvalidOperation:
            raise ManualOrderError(f"bad qty {qty!r}") from None
        if not q.is_finite() or q <= 0:
            raise ManualOrderError("qty must be > 0")
        return cls(sym.upper(), s, q)


def new_client_order_id() -> str:
    return f"manual-{uuid.uuid4().hex[:24]}"  # 31 chars: within Binance's 36-char limit


def build_test_order(app: AppConfig, spec: ManualOrderSpec, prices: PriceSource, *,
                     max_notional: Decimal = DEFAULT_MAX_NOTIONAL,
                     slippage_pct: Decimal = DEFAULT_SLIPPAGE_PCT,
                     now: float | None = None) -> Order:
    if app.is_live:
        raise ManualOrderError("manual test orders are disabled in live mode")
    sym = app.risk.symbols.get(spec.symbol)
    if sym is None:
        raise ManualOrderError(f"{spec.symbol} is not in risk.symbols")
    if spec.symbol not in app.instruments:
        raise ManualOrderError(f"{spec.symbol} has no instruments: entry (no feed price)")
    if not (Decimal(0) <= slippage_pct <= MAX_SLIPPAGE_PCT):
        raise ManualOrderError(f"slippage_pct must be 0..{MAX_SLIPPAGE_PCT}")
    q = prices.latest(spec.symbol)
    if q is None or q.price <= 0:
        raise ManualOrderError(f"no price for {spec.symbol} yet")
    notional = q.price * spec.qty
    if notional > max_notional:
        raise ManualOrderError(f"notional {notional:.2f} > test cap {max_notional} "
                               f"{app.base_currency}; lower qty")
    k = slippage_pct / 100
    limit = q.price * (1 + k) if spec.side is Side.BUY else q.price * (1 - k)
    t = time.time() if now is None else now
    return Order(client_order_id=new_client_order_id(), symbol=spec.symbol,
                 asset_class=sym.asset_class, side=spec.side, qty=spec.qty,
                 order_type=OrderType.LIMIT, limit_price=limit.quantize(Decimal("1e-8")),
                 strategy_id=STRATEGY_ID, tick_ts=q.ts, created_ts=t)


async def place_test_order(app: AppConfig, executor: OrderExecutor, prices: PriceSource,
                           spec: ManualOrderSpec, *, round_trip: bool = False,
                           max_notional: Decimal = DEFAULT_MAX_NOTIONAL,
                           slippage_pct: Decimal = DEFAULT_SLIPPAGE_PCT) -> list[ExecutionReport]:
    """Submit through the executor and wait. round_trip: after a fill, submit the opposite side
    for the filled qty so the account ends where it started."""
    o = build_test_order(app, spec, prices, max_notional=max_notional, slippage_pct=slippage_pct)
    reports = [await executor.submit(o)]
    first = reports[0]
    if round_trip and first.fill is not None:
        back = ManualOrderSpec(spec.symbol, Side.SELL if spec.side is Side.BUY else Side.BUY,
                             first.fill.qty)
        # Cap with headroom: price may have moved since the first leg.
        o2 = build_test_order(app, back, prices, max_notional=max_notional * Decimal("1.1"),
                              slippage_pct=slippage_pct)
        reports.append(await executor.submit(o2))
    return reports
