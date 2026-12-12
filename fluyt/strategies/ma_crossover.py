"""Moving-average crossover, long only. A PIPELINE TEST strategy, not a money maker.

Signal on each bar close (simple moving averages of closes):
  entry: flat (own position 0) and fast crosses ABOVE slow (prev fast <= prev slow, now fast > slow)
         -> BUY `qty` at MARKET.
  exit:  holding and fast < slow -> SELL what this strategy holds (capped at the gate's position).
         Unlike entry, exit is a level check, so an exit that was rejected or partly filled is
         retried on the next bar; a missed entry is not chased.

Position is tracked from this strategy's own fills (on_fill), so it never sells inventory it did
not buy (a manual test leftover, another strategy). Never shorts.

Binance spot takes the BUY commission in the base asset (BTC) unless paid in BNB, so the account
receives qty - fee while the fill (and the risk gate) report qty. With buy_fee_in_base=True the
strategy subtracts fee/price from what it thinks it holds and rounds sells DOWN to lot_step, so an
exit never asks to sell more BTC than the account has. Leftover dust below lot_step counts as flat.
`qty` must be a multiple of lot_step (BTCUSDT LOT_SIZE step: 0.00001) and above min notional (5 USDT).
"""
from __future__ import annotations

from collections import deque
from collections.abc import Sequence
from decimal import Decimal

from fluyt.models import Fill, Side
from fluyt.strategy.base import ZERO, Bar, OrderIntent, PortfolioView, Strategy


class SMA:
    """Simple moving average over the last n values, O(1) per update, exact (Decimal)."""

    def __init__(self, n: int) -> None:
        self.n = n
        self._w: deque[Decimal] = deque()
        self._sum = ZERO

    def update(self, x: Decimal) -> Decimal | None:
        self._w.append(x)
        self._sum += x
        if len(self._w) > self.n:
            self._sum -= self._w.popleft()
        return self._sum / self.n if len(self._w) == self.n else None


class MACrossover(Strategy):
    def __init__(self, symbol: str = "BTCUSD", fast: int = 20, slow: int = 50,
                 qty: str | Decimal = "0.001", lot_step: str | Decimal = "0.00001",
                 buy_fee_in_base: bool = True, strategy_id: str = "mac") -> None:
        q, step = Decimal(str(qty)), Decimal(str(lot_step))
        if not (isinstance(fast, int) and isinstance(slow, int) and 1 <= fast < slow):
            raise ValueError(f"need integers 1 <= fast < slow, got fast={fast!r} slow={slow!r}")
        if not (q.is_finite() and q > 0):
            raise ValueError(f"qty must be > 0, got {qty!r}")
        if not (step.is_finite() and step > 0) or q % step != 0:
            raise ValueError(f"qty {q} must be a positive multiple of lot_step {step}")
        self.strategy_id = strategy_id
        self.symbols = (symbol,)
        self.symbol, self.qty, self.lot_step, self.buy_fee_in_base = symbol, q, step, buy_fee_in_base
        self.fast_n, self.slow_n = fast, slow
        self._fast, self._slow = SMA(fast), SMA(slow)
        self._prev: tuple[Decimal, Decimal] | None = None  # (fast, slow) at the previous bar
        self._last_end: float | None = None
        self.held = ZERO  # this strategy's own position, from its fills

    def _update(self, bar: Bar) -> tuple[Decimal, Decimal] | None:
        """Advance the averages. Returns (prev, now) pairs only when both bars are complete."""
        if self._last_end is not None and bar.end_ts <= self._last_end:
            return None  # duplicate / out-of-order bar: ignore, never double count
        self._last_end = bar.end_ts
        f, s = self._fast.update(bar.close), self._slow.update(bar.close)
        prev, self._prev = self._prev, (f, s) if f is not None and s is not None else None
        return prev if prev is not None and self._prev is not None else None

    def warm_up(self, bars: Sequence[Bar]) -> None:
        for b in bars:
            if b.symbol == self.symbol:
                self._update(b)

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        if bar.symbol != self.symbol:
            return []
        prev = self._update(bar)
        if prev is None or self._prev is None:
            return []
        (pf, ps), (f, s) = prev, self._prev
        if self.held >= self.lot_step:
            if f < s:
                qty = self._round(min(self.held, view.position(self.symbol)))
                if qty > 0:
                    return [OrderIntent(self.symbol, Side.SELL, qty, tag=f"exit fast={f:.2f} slow={s:.2f}")]
            return []
        if pf <= ps and f > s:
            return [OrderIntent(self.symbol, Side.BUY, self.qty, tag=f"entry fast={f:.2f} slow={s:.2f}")]
        return []

    def _round(self, q: Decimal) -> Decimal:
        return (q // self.lot_step) * self.lot_step

    def on_fill(self, fill: Fill) -> None:
        if fill.symbol != self.symbol:
            return
        if fill.side is Side.BUY:
            fee_base = fill.fee / fill.price if self.buy_fee_in_base and fill.price > 0 else ZERO
            self.held += fill.qty - fee_base
        else:
            self.held -= fill.qty
        if self.held < 0:  # cannot happen with sells capped at held; never let it go negative
            self.held = ZERO
