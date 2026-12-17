"""Volatility-targeted trend following (time-series momentum), long/short or long/flat, any bar size
(designed for daily bars). Rules from the strategy research report, not optimized:

  signal   = mean of sign(close / close[n] - 1) over `lookbacks` (default 21, 63, 252 bars, i.e.
             1, 3 and 12 months of trading days) -> one of -1, -1/3, +1/3, +1 with three lookbacks.
             long_only maps negative signals to 0 (flat).
  risk     = annualized stdev of the last `vol_window` daily log returns (x sqrt(bars_per_year)).
  target   = signal x capital x per_symbol_vol / risk / price   (base_asset units), where
             per_symbol_vol = target_vol / sqrt(number of symbols) (equal risk budget, assuming
             uncorrelated symbols: realized portfolio vol is higher when they move together).
             |target notional| is capped at max_notional (keep it inside the risk gate's limits).
  rebalance only when |target - position| > rebalance_buffer x max(|target|, |position|), so a small
             change in vol does not churn spread costs. Quantities are rounded down to lot.

Risk-per-trade mode (risk_per_trade set, e.g. 0.005 = 0.5%): replaces vol targeting with
  stop     = stop_vol_mult x daily vol x price away from the entry close (daily vol = risk /
             sqrt(bars_per_year)); trailed with the price (never loosened) while the trade runs.
  target   = signal x capital x risk_per_trade / stop distance (%)  -> a stop-out loses at most
             about risk_per_trade of capital (plus gap/slippage past the stop).
  exit     = a bar whose low (long) / high (short) touches the stop -> target 0; no re-entry in the
             same direction for reentry_bars bars unless the signal flips.
  The stop is checked on completed bars, so on daily bars an exit can come up to a day late; the
  risk gate's effective-leverage cap (risk.leverage) bounds what such a gap can cost.

Sizing uses a FIXED `capital` (no compounding) because a strategy sees positions, not equity.
Position comes from the risk gate's view (PortfolioView), so a rejected or missed order is simply
retried on the next bar. MARKET orders only. Sync, deterministic, picklable.
"""
from __future__ import annotations

import math
from collections import deque
from collections.abc import Sequence
from decimal import ROUND_DOWN, Decimal

from fluyt.models import Side
from fluyt.strategy.base import ZERO, Bar, OrderIntent, PortfolioView, Strategy


def trend_signal(closes: Sequence[Decimal], lookbacks: Sequence[int]) -> float | None:
    """Mean sign of the lookback returns ending at closes[-1]; None until the longest is available."""
    if len(closes) <= max(lookbacks):
        return None
    last = closes[-1]
    return sum((last > closes[-1 - n]) - (last < closes[-1 - n]) for n in lookbacks) / len(lookbacks)


def realized_vol(closes: Sequence[Decimal], window: int, bars_per_year: float) -> float | None:
    """Annualized sample stdev of the last `window` log returns; None if too short or zero."""
    if len(closes) <= window:
        return None
    xs = [float(c) for c in list(closes)[-window - 1:]]
    rets = [math.log(b / a) for a, b in zip(xs, xs[1:])]
    m = sum(rets) / len(rets)
    var = sum((r - m) ** 2 for r in rets) / (len(rets) - 1)
    return math.sqrt(var * bars_per_year) if var > 0 else None


class TrendVolTarget(Strategy):
    def __init__(self, symbols: Sequence[str] = ("EURUSD",), capital: str | Decimal = "100000",
                 target_vol: float = 0.10, lookbacks: Sequence[int] = (21, 63, 252),
                 vol_window: int = 60, bars_per_year: float = 260.0, long_only: bool = False,
                 max_notional: str | Decimal | None = None, rebalance_buffer: float = 0.2,
                 lot: str | Decimal = "1", strategy_id: str = "tvt",
                 risk_per_trade: float | None = None, stop_vol_mult: float = 3.0,
                 reentry_bars: int = 20) -> None:
        cap, step = Decimal(str(capital)), Decimal(str(lot))
        mx = None if max_notional is None else Decimal(str(max_notional))
        syms = tuple(symbols)
        lbs = tuple(lookbacks)
        if not syms or len(set(syms)) != len(syms) or not all(isinstance(s, str) and s for s in syms):
            raise ValueError(f"symbols must be distinct non-empty strings, got {symbols!r}")
        if not (cap.is_finite() and cap > 0):
            raise ValueError(f"capital must be > 0, got {capital!r}")
        if not (isinstance(target_vol, (int, float)) and 0 < target_vol <= 1):
            raise ValueError(f"target_vol must be in (0, 1], got {target_vol!r}")
        if not lbs or not all(isinstance(n, int) and not isinstance(n, bool) and n >= 1 for n in lbs):
            raise ValueError(f"lookbacks must be positive integers, got {lookbacks!r}")
        if not (isinstance(vol_window, int) and vol_window >= 2):
            raise ValueError(f"vol_window must be an integer >= 2, got {vol_window!r}")
        if not (isinstance(bars_per_year, (int, float)) and bars_per_year > 0):
            raise ValueError(f"bars_per_year must be > 0, got {bars_per_year!r}")
        if mx is not None and not (mx.is_finite() and mx > 0):
            raise ValueError(f"max_notional must be > 0, got {max_notional!r}")
        if not (isinstance(rebalance_buffer, (int, float)) and 0 <= rebalance_buffer < 1):
            raise ValueError(f"rebalance_buffer must be in [0, 1), got {rebalance_buffer!r}")
        if not (step.is_finite() and step > 0):
            raise ValueError(f"lot must be > 0, got {lot!r}")
        if risk_per_trade is not None and not (isinstance(risk_per_trade, (int, float))
                                               and 0 < risk_per_trade <= 0.05):
            raise ValueError(f"risk_per_trade must be in (0, 0.05], got {risk_per_trade!r}")
        if not (isinstance(stop_vol_mult, (int, float)) and stop_vol_mult > 0):
            raise ValueError(f"stop_vol_mult must be > 0, got {stop_vol_mult!r}")
        if not (isinstance(reentry_bars, int) and reentry_bars >= 0):
            raise ValueError(f"reentry_bars must be an integer >= 0, got {reentry_bars!r}")
        self.risk_per_trade = None if risk_per_trade is None else float(risk_per_trade)
        self.stop_vol_mult, self.reentry_bars = float(stop_vol_mult), reentry_bars
        self.stops: dict[str, tuple[int, Decimal]] = {}  # symbol -> (direction, stop price)
        self._stopped: dict[str, tuple[int, int]] = {}  # symbol -> (direction, bar no. of the stop)
        self._nbar: dict[str, int] = {s: 0 for s in syms}
        self.strategy_id = strategy_id
        self.symbols = syms
        self.capital, self.target_vol, self.lookbacks = cap, float(target_vol), lbs
        self.vol_window, self.bars_per_year, self.long_only = vol_window, float(bars_per_year), long_only
        self.max_notional, self.buffer, self.lot = mx, float(rebalance_buffer), step
        self.per_symbol_vol = self.target_vol / math.sqrt(len(syms))
        n = max(max(lbs), vol_window) + 1
        self._closes: dict[str, deque[Decimal]] = {s: deque(maxlen=n) for s in syms}
        self._last_end: dict[str, float] = {}

    def _update(self, bar: Bar) -> bool:
        last = self._last_end.get(bar.symbol)
        if last is not None and bar.end_ts <= last:
            return False  # duplicate / out-of-order bar: never double count
        self._last_end[bar.symbol] = bar.end_ts
        self._closes[bar.symbol].append(bar.close)
        self._nbar[bar.symbol] += 1
        return True

    def warm_up(self, bars: Sequence[Bar]) -> None:
        for b in bars:
            if b.symbol in self._closes:
                self._update(b)

    def target(self, symbol: str) -> Decimal | None:
        """Target signed position in base_asset units from the closes seen so far."""
        closes = self._closes[symbol]
        sig = trend_signal(closes, self.lookbacks)
        vol = realized_vol(closes, self.vol_window, self.bars_per_year)
        if sig is None or vol is None:
            return None
        if self.long_only:
            sig = max(sig, 0.0)
        price = closes[-1]
        if self.risk_per_trade is not None:
            stop_pct = self.stop_vol_mult * vol / math.sqrt(self.bars_per_year)
            notional = self.capital * Decimal(repr(sig * self.risk_per_trade / stop_pct))
        else:
            notional = self.capital * Decimal(repr(sig * self.per_symbol_vol / vol))
        if self.max_notional is not None:
            notional = max(-self.max_notional, min(self.max_notional, notional))
        units = (abs(notional) / price / self.lot).to_integral_value(ROUND_DOWN) * self.lot
        return units if notional >= 0 else -units

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        if bar.symbol not in self._closes or not self._update(bar):
            return []
        tgt = self.target(bar.symbol)
        if tgt is None:
            return []
        pos = view.position(bar.symbol)
        if self.risk_per_trade is not None:
            tgt = self._apply_stop(bar, pos, tgt)
        delta = tgt - pos
        if delta == 0 or abs(delta) <= Decimal(repr(self.buffer)) * max(abs(tgt), abs(pos)):
            return []
        qty = (abs(delta) / self.lot).to_integral_value(ROUND_DOWN) * self.lot
        if qty <= ZERO:
            return []
        side = Side.BUY if delta > 0 else Side.SELL
        tag = f"target={tgt} pos={pos}"
        if tgt != 0 and pos != 0 and (tgt > 0) != (pos > 0) and abs(pos) < qty:
            # Flip: close first, then open. The close is a reducing order, so the risk gate's entry
            # guards and order cap never block it; only the new leg is checked as an entry.
            return [OrderIntent(bar.symbol, side, abs(pos), tag=f"close {tag}"),
                    OrderIntent(bar.symbol, side, qty - abs(pos), tag=f"open {tag}")]
        return [OrderIntent(bar.symbol, side, qty, tag=tag)]

    def _stop_distance(self, symbol: str) -> Decimal:
        vol = realized_vol(self._closes[symbol], self.vol_window, self.bars_per_year)
        assert vol is not None  # target() returned a value
        return self._closes[symbol][-1] * Decimal(repr(self.stop_vol_mult * vol / math.sqrt(self.bars_per_year)))

    def _apply_stop(self, bar: Bar, pos: Decimal, tgt: Decimal) -> Decimal:
        """Protective (trailing) stop: returns the target after stop handling."""
        sym, n = bar.symbol, self._nbar[bar.symbol]
        d_pos = (pos > 0) - (pos < 0)
        st = self.stops.get(sym)
        if d_pos and st is not None and st[0] == d_pos:
            hit = bar.low <= st[1] if d_pos > 0 else bar.high >= st[1]
            if hit:
                del self.stops[sym]
                self._stopped[sym] = (d_pos, n)
                return ZERO
        d_tgt = (tgt > 0) - (tgt < 0)
        sp = self._stopped.get(sym)
        if sp is not None:
            if d_tgt == sp[0] and n - sp[1] < self.reentry_bars:
                return ZERO  # (also keeps retrying an exit that did not go through)
            del self._stopped[sym]
        if d_tgt == 0:
            self.stops.pop(sym, None)
            return tgt
        dist = self._stop_distance(sym)
        level = bar.close - d_tgt * dist
        if d_pos != d_tgt or st is None or st[0] != d_tgt:
            self.stops[sym] = (d_tgt, level)  # new entry (re-set every bar until it fills)
        else:  # trail, never loosen
            self.stops[sym] = (d_tgt, max(st[1], level) if d_tgt > 0 else min(st[1], level))
        return tgt
