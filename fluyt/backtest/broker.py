"""Simulated broker for backtests. Implements the executor's Broker protocol (IOC fills).

Fill model: the order reaches the venue at now + latency_s and fills at the OPEN of the bar trading
at that moment (or the next bar, if within max_fill_wait_s), moved against the order by
slippage_bps. Quantity is capped by max_volume_participation of that bar's volume (rest unfilled).
Fee = fee_bps of notional, charged in base currency. Spot rules: no shorting, buys need cash.
The broker's cash/positions are the backtest's account of record (equity, PnL)."""
from __future__ import annotations

import bisect
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal

from fluyt.backtest.config import BacktestConfig
from fluyt.execution.broker import BrokerError, BrokerOrderNotFound
from fluyt.models import Fill, Order, OrderType, Side
from fluyt.strategy.base import Bar

ZERO = Decimal(0)
_BPS = Decimal("0.0001")


@dataclass(slots=True)
class _Pos:
    qty: Decimal = ZERO
    avg: Decimal = ZERO


class SimBroker:
    is_live = False

    def __init__(self, bars: Mapping[str, list[Bar]], cfg: BacktestConfig,
                 clock: Callable[[], float]) -> None:
        self._bars = bars
        self._starts = {s: [b.start_ts for b in bs] for s, bs in bars.items()}
        self.cfg, self._clock = cfg, clock
        self._slip, self._fee = cfg.slippage_bps * _BPS, cfg.fee_bps * _BPS
        self.cash: Decimal = cfg.initial_cash
        self.positions: dict[str, _Pos] = {}
        self.fills: list[Fill] = []
        self._by_id: dict[str, Fill] = {}
        self.fees_paid = ZERO
        self.funding_paid = ZERO
        self._funding = cfg.funding_bps_per_8h * _BPS / Decimal(28800)  # per second
        self.turnover = ZERO
        self.trade_pnls: list[Decimal] = []  # realized PnL (gross of fees) per position-reducing fill

    def _fill_bar(self, symbol: str, t: float) -> Bar | None:
        starts = self._starts.get(symbol)
        if not starts:
            return None
        i = bisect.bisect_right(starts, t) - 1  # bar with start <= t
        bars = self._bars[symbol]
        if i >= 0 and t < bars[i].end_ts:
            return bars[i]
        j = i + 1  # next bar after a gap
        if j < len(bars) and bars[j].start_ts - t <= self.cfg.max_fill_wait_s:
            return bars[j]
        return None

    async def submit_order(self, order: Order) -> Fill:
        if order.client_order_id in self._by_id:  # idempotent on client_order_id
            return self._by_id[order.client_order_id]
        t = self._clock() + self.cfg.latency_s
        bar = self._fill_bar(order.symbol, t)
        if bar is None:
            raise BrokerError(f"no market data for {order.symbol} at fill time")
        buy = order.side is Side.BUY
        px = bar.open * (1 + self._slip) if buy else bar.open * (1 - self._slip)
        if order.order_type is OrderType.LIMIT:
            if order.limit_price is None or (buy and px > order.limit_price) or (
                    not buy and px < order.limit_price):
                raise BrokerError("limit not marketable (IOC)")
        qty = order.qty
        cap = self.cfg.max_volume_participation
        if cap is not None:
            qty = min(qty, bar.volume * cap)
            if qty <= 0:
                raise BrokerError("no liquidity in fill bar")
        pos = self.positions.get(order.symbol, _Pos())
        if not buy and not self.cfg.allow_short and qty > pos.qty:
            raise BrokerError(f"insufficient {order.symbol} balance: have {pos.qty}, sell {qty}")
        fee = px * qty * self._fee
        if buy and self.cfg.enforce_cash and px * qty + fee > self.cash:
            raise BrokerError(f"insufficient cash: need {px * qty + fee:.2f}, have {self.cash:.2f}")
        fill = Fill(order.client_order_id, order.symbol, order.asset_class, order.side, qty, px, fee, t)
        self._apply(fill)
        return fill

    def _apply(self, f: Fill) -> None:
        delta = f.side.sign * f.qty
        p = self.positions.setdefault(f.symbol, _Pos())
        if p.qty == 0 or (p.qty > 0) == (delta > 0):
            new = p.qty + delta
            p.avg = (p.avg * abs(p.qty) + f.price * f.qty) / abs(new)
            p.qty = new
        else:
            closed = min(abs(delta), abs(p.qty))
            self.trade_pnls.append((f.price - p.avg) * closed * (1 if p.qty > 0 else -1))
            new = p.qty + delta
            p.avg = ZERO if new == 0 else (f.price if (new > 0) != (p.qty > 0) else p.avg)
            p.qty = new
        self.cash -= delta * f.price + f.fee
        self.fees_paid += f.fee
        self.turnover += f.qty * f.price
        self.fills.append(f)
        self._by_id[f.client_order_id] = f

    async def get_order(self, client_order_id: str) -> Fill | None:
        try:
            return self._by_id[client_order_id]
        except KeyError:
            raise BrokerOrderNotFound(client_order_id) from None

    async def cancel_all(self) -> None:
        return None  # IOC: nothing rests

    def accrue_funding(self, marks: Mapping[str, Decimal], dt_s: float) -> None:
        """Charge funding for dt_s seconds on every open position at its mark (futures only)."""
        if not self._funding or dt_s <= 0:
            return
        notional = sum((abs(p.qty) * marks.get(s, p.avg) for s, p in self.positions.items() if p.qty), ZERO)
        cost = notional * self._funding * Decimal(repr(dt_s))
        self.cash -= cost
        self.funding_paid += cost

    def equity(self, marks: Mapping[str, Decimal]) -> Decimal:
        """Cash + positions at marks (falls back to avg cost for a symbol with no mark)."""
        return self.cash + sum((p.qty * marks.get(s, p.avg) for s, p in self.positions.items() if p.qty),
                               ZERO)
