"""Trend ensemble, long/flat, volatility-targeted. Designed for Binance spot BTC + ETH on daily bars
(research/crypto_trend_report.py: walk-forward, cross-asset and cost tests; rules NOT fitted per coin).

  signal   = mean of three classic trend rules, each averaged over `lookbacks` (default 20, 50, 100,
             200 bars):
               momentum : sign(close / close[n] - 1)                       -> -1, 0, +1
               moving avg: sign(close - SMA(n))                             -> -1, 0, +1
               breakout : 1 after a close at the n-bar high, 0 after a close at the n//2-bar low
                          (state kept per lookback)                         ->  0 or 1
             then floored at 0 (long/flat: spot, no shorts). Ranges 0..1 in steps of 1/12.
             `rules` picks a subset (research only: robustness of each family alone).
             Three rule families and four horizons, so no single parameter carries the result.
  risk     = annualized stdev of the last `vol_window` log returns (x sqrt(bars_per_year)).
  weight   = signal x target_vol / sqrt(number of symbols) / risk, capped at max_weight
             (default 1 / number of symbols, so the book never exceeds `capital`: spot, no leverage).
  target   = weight x capital / price, rounded DOWN to the symbol's lot step.
  rebalance only when |target - position| > rebalance_buffer x max(|target|, |position|), or when the
             target is flat; orders under min_notional are skipped (exchange minimum, fee dust).

Sizing uses a FIXED `capital` (no compounding: a strategy sees positions, not equity). Position is
the risk gate's view, so a rejected order is retried on the next bar.

Binance spot takes the BUY commission in the base asset (unless paid in BNB): after buying q the
wallet holds q x (1 - fee) while the risk gate records q. With buy_fee_in_base the strategy treats a
long as position x (1 - buy_fee_rate) when sizing sells, so an exit never asks for more coin than
the wallet holds; the leftover dust (< fee) stays under min_notional and the gate's
flat_dust_notional. MARKET orders only. Sync, deterministic, picklable.
"""
from __future__ import annotations

import math
from collections import deque
from collections.abc import Mapping, Sequence
from decimal import ROUND_DOWN, Decimal

from fluyt.models import Side
from fluyt.strategies.trend_vol import realized_vol
from fluyt.strategy.base import ZERO, Bar, OrderIntent, PortfolioView, Strategy


RULES = ("momentum", "sma", "breakout")


def momentum_vote(closes: Sequence[Decimal], n: int) -> int:
    last, ref = closes[-1], closes[-1 - n]
    return (last > ref) - (last < ref)


def sma_vote(closes: Sequence[Decimal], n: int) -> int:
    xs = list(closes)[-n:]
    mean = sum(xs, ZERO) / n
    return (xs[-1] > mean) - (xs[-1] < mean)


def breakout_update(state: int, closes: Sequence[Decimal], n: int) -> int:
    """Long after a close at the n-bar high (inclusive), flat after a close at the n//2-bar low."""
    xs = list(closes)
    last = xs[-1]
    if len(xs) >= n and last >= max(xs[-n:]):
        return 1
    m = max(2, n // 2)
    if len(xs) >= m and last <= min(xs[-m:]):
        return 0
    return state


class TrendEnsemble(Strategy):
    def __init__(self, symbols: Sequence[str] = ("BTCUSD", "ETHUSD"), capital: str | Decimal = "10000",
                 target_vol: float = 0.5, lookbacks: Sequence[int] = (20, 50, 100, 200),
                 vol_window: int = 60, bars_per_year: float = 365.0, max_weight: float | None = None,
                 rebalance_buffer: float = 0.2, lot: Mapping[str, str | Decimal] | str | Decimal = "0.00001",
                 min_notional: str | Decimal = "10", buy_fee_in_base: bool = False,
                 buy_fee_rate: str | Decimal = "0.001", rules: Sequence[str] = RULES,
                 strategy_id: str = "tre") -> None:
        syms = tuple(symbols)
        lbs = tuple(lookbacks)
        rs = tuple(rules)
        if not rs or len(set(rs)) != len(rs) or not set(rs) <= set(RULES):
            raise ValueError(f"rules must be distinct names from {RULES}, got {rules!r}")
        cap = Decimal(str(capital))
        mn, fee = Decimal(str(min_notional)), Decimal(str(buy_fee_rate))
        if not syms or len(set(syms)) != len(syms) or not all(isinstance(s, str) and s for s in syms):
            raise ValueError(f"symbols must be distinct non-empty strings, got {symbols!r}")
        if not (cap.is_finite() and cap > 0):
            raise ValueError(f"capital must be > 0, got {capital!r}")
        if not (isinstance(target_vol, (int, float)) and 0 < target_vol <= 2):
            raise ValueError(f"target_vol must be in (0, 2], got {target_vol!r}")
        if not lbs or not all(isinstance(n, int) and not isinstance(n, bool) and n >= 2 for n in lbs):
            raise ValueError(f"lookbacks must be integers >= 2, got {lookbacks!r}")
        if not (isinstance(vol_window, int) and not isinstance(vol_window, bool) and vol_window >= 2):
            raise ValueError(f"vol_window must be an integer >= 2, got {vol_window!r}")
        if not (isinstance(bars_per_year, (int, float)) and bars_per_year > 0):
            raise ValueError(f"bars_per_year must be > 0, got {bars_per_year!r}")
        mw = 1.0 / len(syms) if max_weight is None else max_weight
        if not (isinstance(mw, (int, float)) and 0 < mw <= 1):
            raise ValueError(f"max_weight must be in (0, 1], got {max_weight!r}")
        if not (isinstance(rebalance_buffer, (int, float)) and 0 <= rebalance_buffer < 1):
            raise ValueError(f"rebalance_buffer must be in [0, 1), got {rebalance_buffer!r}")
        lots_in = dict(lot) if isinstance(lot, Mapping) else {s: lot for s in syms}
        if set(lots_in) != set(syms):
            raise ValueError(f"lot must give one step per symbol {syms}, got {sorted(lots_in)}")
        lots = {s: Decimal(str(v)) for s, v in lots_in.items()}
        if not all(v.is_finite() and v > 0 for v in lots.values()):
            raise ValueError(f"lot steps must be > 0, got {lot!r}")
        if not (mn.is_finite() and mn >= 0):
            raise ValueError(f"min_notional must be >= 0, got {min_notional!r}")
        if not (fee.is_finite() and 0 <= fee < Decimal("0.05")):
            raise ValueError(f"buy_fee_rate must be in [0, 0.05), got {buy_fee_rate!r}")
        self.strategy_id = strategy_id
        self.symbols = syms
        self.rules = rs
        self.capital, self.target_vol, self.lookbacks = cap, float(target_vol), lbs
        self.vol_window, self.bars_per_year = vol_window, float(bars_per_year)
        self.max_weight, self.buffer, self.lot = float(mw), float(rebalance_buffer), lots
        self.min_notional, self.buy_fee_in_base, self.buy_fee_rate = mn, bool(buy_fee_in_base), fee
        self.per_symbol_vol = self.target_vol / math.sqrt(len(syms))
        n = max(max(lbs), vol_window) + 1
        self._closes: dict[str, deque[Decimal]] = {s: deque(maxlen=n) for s in syms}
        self._breakout: dict[str, dict[int, int]] = {s: dict.fromkeys(lbs, 0) for s in syms}
        self._last_end: dict[str, float] = {}

    def _update(self, bar: Bar) -> bool:
        last = self._last_end.get(bar.symbol)
        if last is not None and bar.end_ts <= last:
            return False  # duplicate / out-of-order bar: never double count
        self._last_end[bar.symbol] = bar.end_ts
        closes = self._closes[bar.symbol]
        closes.append(bar.close)
        st = self._breakout[bar.symbol]
        for n in self.lookbacks:
            st[n] = breakout_update(st[n], closes, n)
        return True

    def warm_up(self, bars: Sequence[Bar]) -> None:
        for b in bars:
            if b.symbol in self._closes:
                self._update(b)

    def signal(self, symbol: str) -> float | None:
        """Ensemble vote in [0, 1]; None until the longest lookback is available."""
        closes = self._closes[symbol]
        if len(closes) <= max(self.lookbacks):
            return None
        k = len(self.lookbacks)
        votes = {"momentum": lambda: sum(momentum_vote(closes, n) for n in self.lookbacks) / k,
                 "sma": lambda: sum(sma_vote(closes, n) for n in self.lookbacks) / k,
                 "breakout": lambda: sum(self._breakout[symbol].values()) / k}
        return max(0.0, sum(votes[r]() for r in self.rules) / len(self.rules))

    def target(self, symbol: str) -> Decimal | None:
        """Target position in base_asset units (>= 0) from the closes seen so far."""
        sig = self.signal(symbol)
        vol = realized_vol(self._closes[symbol], self.vol_window, self.bars_per_year)
        if sig is None or vol is None:
            return None
        w = min(self.max_weight, sig * self.per_symbol_vol / vol)
        price = self._closes[symbol][-1]
        step = self.lot[symbol]
        return (self.capital * Decimal(repr(w)) / price / step).to_integral_value(ROUND_DOWN) * step

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        if bar.symbol not in self._closes or not self._update(bar):
            return []
        tgt = self.target(bar.symbol)
        if tgt is None:
            return []
        pos = view.position(bar.symbol)
        if pos < 0:  # a short here was not opened by this long/flat strategy: leave it alone
            return []
        if pos > 0 and self.buy_fee_in_base:
            pos = pos * (1 - self.buy_fee_rate)  # what the wallet holds after base-asset buy fees
        delta = tgt - pos
        if delta == 0 or (tgt > 0 and abs(delta) <= Decimal(repr(self.buffer)) * max(tgt, abs(pos))):
            return []
        step = self.lot[bar.symbol]
        qty = (abs(delta) / step).to_integral_value(ROUND_DOWN) * step
        if delta < 0:
            qty = min(qty, (pos / step).to_integral_value(ROUND_DOWN) * step)
        if qty <= ZERO or qty * bar.close < self.min_notional:
            return []
        side = Side.BUY if delta > 0 else Side.SELL
        return [OrderIntent(bar.symbol, side, qty, tag=f"target={tgt:f} pos={view.position(bar.symbol):f}")]
