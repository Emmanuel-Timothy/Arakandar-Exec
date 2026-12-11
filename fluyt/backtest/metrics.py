"""Standard backtest metrics from the equity curve and fills."""
from __future__ import annotations

import math
from collections import Counter
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from typing import Any


@dataclass(frozen=True, slots=True)
class Metrics:
    start_equity: Decimal
    end_equity: Decimal
    pnl: Decimal  # end - start, after fees
    return_pct: float
    sharpe: float | None  # annualized, daily returns, rf = 0; None if < 2 days or flat
    max_drawdown_pct: float  # peak-to-trough on the per-bar equity curve, positive number
    max_drawdown: float  # same, in base currency
    orders: int
    fills: int
    partial_fills: int
    rejected: int
    rejects_by_reason: dict[str, int] = field(default_factory=dict)
    fees: Decimal = Decimal(0)
    turnover: Decimal = Decimal(0)
    closed_trades: int = 0  # position-reducing fills
    win_rate: float | None = None
    days: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {k: (str(v) if isinstance(v, Decimal) else v) for k, v in asdict(self).items()}


def sharpe(daily_equity: list[float], annualization_days: int) -> float | None:
    rets = [b / a - 1 for a, b in zip(daily_equity, daily_equity[1:]) if a > 0]
    if len(rets) < 2:
        return None
    mean = sum(rets) / len(rets)
    var = sum((r - mean) ** 2 for r in rets) / (len(rets) - 1)
    if var <= 0:
        return None
    return mean / math.sqrt(var) * math.sqrt(annualization_days)


def max_drawdown(equity: list[float]) -> tuple[float, float]:
    """(pct, abs) of the deepest peak-to-trough fall."""
    peak, dd_pct, dd_abs = -math.inf, 0.0, 0.0
    for e in equity:
        peak = max(peak, e)
        if peak > 0:
            if (peak - e) / peak * 100 > dd_pct:
                dd_pct = (peak - e) / peak * 100
            dd_abs = max(dd_abs, peak - e)
    return dd_pct, dd_abs


def compute(start: Decimal, end: Decimal, equity: list[float], daily_equity: list[float], *,
            orders: int, fills: int, partial_fills: int, rejects: Counter[str], fees: Decimal,
            turnover: Decimal, trade_pnls: list[Decimal], annualization_days: int) -> Metrics:
    dd_pct, dd_abs = max_drawdown(equity)
    wins = sum(1 for p in trade_pnls if p > 0)
    return Metrics(
        start_equity=start, end_equity=end, pnl=end - start,
        return_pct=float((end / start - 1) * 100) if start else 0.0,
        sharpe=sharpe(daily_equity, annualization_days), max_drawdown_pct=dd_pct, max_drawdown=dd_abs,
        orders=orders, fills=fills, partial_fills=partial_fills, rejected=sum(rejects.values()),
        rejects_by_reason=dict(rejects.most_common()), fees=fees, turnover=turnover,
        closed_trades=len(trade_pnls), win_rate=wins / len(trade_pnls) if trade_pnls else None,
        days=max(0, len(daily_equity) - 1),
    )
