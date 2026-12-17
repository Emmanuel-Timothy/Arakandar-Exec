"""Hourly channel breakout with a stop-loss and per-trade risk sizing. Designed for crypto on Binance
USD-M futures (long and short); research/intraday/ (1,044 configs, picked on 2020-22, tested 2023-26).

Hourly series are built inside the strategy from the bars it receives, so it runs on 1h bars or on
any shorter bar that divides an hour (15m checks entries and stops four times an hour).

  channel  = highest high / lowest low of the last `channel_hours` COMPLETED hours (current excluded)
  filter   = EMA(`ema_hours`) of completed hourly closes: longs only above it, shorts only below
  entry    = flat and bar close > channel high (long) or < channel low (short, if allow_short)
  stop     = signal close -/+ stop_atr x ATR(`atr_hours`, Wilder) of completed hours; fixed for the
             trade (no trailing). Exit when a bar CLOSES through it: a software stop, MARKET order.
  time     = exit after `max_hold_hours` in the trade
  size     = risk_per_trade x capital / stop distance (what a stop-out loses, before fees and
             slippage), capped at max_notional_per_trade x capital and by max_total_notional x capital
             across this strategy's open positions; rounded DOWN to the lot step; skipped under
             min_notional.

Fixed `capital` (no compounding, a strategy sees positions, not equity). The stop is a software stop:
it is checked only at bar closes while the bot runs, and a gap fills worse than the stop price. If
the bot restarts mid-trade the stop and entry time are rebuilt from the current bar (a new stop
stop_atr x ATR away, hold timer restarted). MARKET orders only. Sync, deterministic, picklable.
"""
from __future__ import annotations

import math
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal

from fluyt.models import Side
from fluyt.strategy.base import ZERO, Bar, OrderIntent, PortfolioView, Strategy

HOUR = 3600.0


@dataclass(slots=True)
class _Hour:
    start: float
    high: Decimal
    low: Decimal
    close: Decimal


@dataclass(frozen=True, slots=True)
class _Snap:
    """Hourly state from completed hours BEFORE the current bar (the current hour never counts)."""

    high: Decimal
    low: Decimal
    ema: float
    atr: float


@dataclass(slots=True)
class _Trade:
    side: int  # +1 long, -1 short
    stop: Decimal
    opened_ts: float


class _Hourly:
    """Completed hourly bars plus EMA and Wilder ATR, updated once per completed hour."""

    def __init__(self, channel: int, ema_n: int, atr_n: int) -> None:
        self.channel, self.atr_n = channel, atr_n
        self.alpha = 2.0 / (ema_n + 1)
        self.highs: deque[Decimal] = deque(maxlen=channel)
        self.lows: deque[Decimal] = deque(maxlen=channel)
        self.cur: _Hour | None = None
        self.prev_close: Decimal | None = None
        self.ema: float | None = None
        self.atr: float | None = None
        self.count = 0  # completed hours
        self.last_end = -math.inf

    def add(self, b: Bar) -> bool:
        """Feed one bar (<= 1h). Returns False for a duplicate / out-of-order bar."""
        if b.end_ts <= self.last_end:
            return False
        self.last_end = b.end_ts
        start = math.floor(b.start_ts / HOUR) * HOUR
        if self.cur is not None and start > self.cur.start:
            self._close()
        if self.cur is None:
            self.cur = _Hour(start, b.high, b.low, b.close)
        else:
            self.cur.high, self.cur.low, self.cur.close = max(self.cur.high, b.high), min(self.cur.low, b.low), b.close
        if b.end_ts >= start + HOUR:  # this bar ends the hour
            self._close()
        return True

    def _close(self) -> None:
        h = self.cur
        assert h is not None
        self.cur = None
        tr = float(h.high - h.low) if self.prev_close is None else float(
            max(h.high - h.low, abs(h.high - self.prev_close), abs(h.low - self.prev_close)))
        self.atr = tr if self.atr is None else self.atr + (tr - self.atr) / self.atr_n
        c = float(h.close)
        self.ema = c if self.ema is None else self.ema + self.alpha * (c - self.ema)
        self.highs.append(h.high)
        self.lows.append(h.low)
        self.prev_close = h.close
        self.count += 1

    def snap(self, warm: int) -> _Snap | None:
        if self.count < warm or len(self.highs) < self.channel or self.atr is None or self.ema is None:
            return None
        return _Snap(max(self.highs), min(self.lows), self.ema, self.atr)


class HourlyBreakout(Strategy):
    def __init__(self, symbols: Sequence[str] = ("BTCUSD", "ETHUSD"), capital: str | Decimal = "10000",
                 risk_per_trade: float = 0.0025, max_notional_per_trade: float = 1.0,
                 max_total_notional: float = 1.5, channel_hours: int = 96, stop_atr: float = 3.0,
                 atr_hours: int = 14, ema_hours: int = 200, max_hold_hours: float = 384,
                 allow_short: bool = True, lot: Mapping[str, str | Decimal] | str | Decimal = "0.001",
                 min_notional: str | Decimal = "10", strategy_id: str = "hbo") -> None:
        syms = tuple(symbols)
        cap, mn = Decimal(str(capital)), Decimal(str(min_notional))
        if not syms or len(set(syms)) != len(syms) or not all(isinstance(s, str) and s for s in syms):
            raise ValueError(f"symbols must be distinct non-empty strings, got {symbols!r}")
        if not (cap.is_finite() and cap > 0):
            raise ValueError(f"capital must be > 0, got {capital!r}")
        for name, v, lo, hi in (("risk_per_trade", risk_per_trade, 0, 0.02),
                                ("max_notional_per_trade", max_notional_per_trade, 0, 3),
                                ("max_total_notional", max_total_notional, 0, 3),
                                ("stop_atr", stop_atr, 0, 20), ("max_hold_hours", max_hold_hours, 0, 10_000)):
            if not (isinstance(v, (int, float)) and not isinstance(v, bool) and lo < v <= hi):
                raise ValueError(f"{name} must be in ({lo}, {hi}], got {v!r}")
        for name, n in (("channel_hours", channel_hours), ("atr_hours", atr_hours), ("ema_hours", ema_hours)):
            if not (isinstance(n, int) and not isinstance(n, bool) and n >= 2):
                raise ValueError(f"{name} must be an integer >= 2, got {n!r}")
        lots_in = dict(lot) if isinstance(lot, Mapping) else {s: lot for s in syms}
        if set(lots_in) != set(syms):
            raise ValueError(f"lot must give one step per symbol {syms}, got {sorted(lots_in)}")
        lots = {s: Decimal(str(v)) for s, v in lots_in.items()}
        if not all(v.is_finite() and v > 0 for v in lots.values()):
            raise ValueError(f"lot steps must be > 0, got {lot!r}")
        if not (mn.is_finite() and mn >= 0):
            raise ValueError(f"min_notional must be >= 0, got {min_notional!r}")
        self.strategy_id, self.symbols = strategy_id, syms
        self.capital, self.min_notional, self.lot = cap, mn, lots
        self.risk = Decimal(repr(float(risk_per_trade)))
        self.max_trade = Decimal(repr(float(max_notional_per_trade))) * cap
        self.max_total = Decimal(repr(float(max_total_notional))) * cap
        self.stop_atr, self.max_hold_s = float(stop_atr), float(max_hold_hours) * HOUR
        self.allow_short = bool(allow_short)
        self.warm = max(channel_hours, atr_hours, ema_hours)
        self._h = {s: _Hourly(channel_hours, ema_hours, atr_hours) for s in syms}
        self._trades: dict[str, _Trade] = {}
        self._last_px: dict[str, Decimal] = {}

    def warm_up(self, bars: Sequence[Bar]) -> None:
        for b in bars:
            if b.symbol in self._h:
                self._h[b.symbol].add(b)
                self._last_px[b.symbol] = b.close

    def _stop_dist(self, sn: _Snap) -> Decimal:
        return Decimal(repr(self.stop_atr * sn.atr))

    def _open_notional(self, view: PortfolioView, skip: str) -> Decimal:
        return sum((abs(view.position(s)) * self._last_px[s] for s in self.symbols
                    if s != skip and s in self._last_px), ZERO)

    def _floor(self, symbol: str, qty: Decimal) -> Decimal:
        step = self.lot[symbol]
        return (qty / step).to_integral_value(ROUND_DOWN) * step

    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        h = self._h.get(bar.symbol)
        if h is None or bar.end_ts <= h.last_end:
            return []
        sn = h.snap(self.warm)  # before this bar: the channel excludes the current hour
        h.add(bar)
        sym, px = bar.symbol, bar.close
        self._last_px[sym] = px
        if sn is None:
            return []
        pos = view.position(sym)
        tr = self._trades.get(sym)
        if pos == 0:
            self._trades.pop(sym, None)  # stopped out / rejected entry / flattened by the gate
            return self._entry(bar, sn, view)
        side = 1 if pos > 0 else -1
        if tr is None or tr.side != side:  # restart mid-trade, or a position we did not open
            tr = self._trades[sym] = _Trade(side, px - side * self._stop_dist(sn), bar.end_ts)
        stop_hit = (px <= tr.stop) if side > 0 else (px >= tr.stop)
        timed_out = bar.end_ts - tr.opened_ts >= self.max_hold_s
        if not (stop_hit or timed_out):
            return []
        why = "stop" if stop_hit else "time"
        return [OrderIntent(sym, Side.SELL if side > 0 else Side.BUY, abs(pos),
                            tag=f"exit={why} stop={tr.stop:f} close={px:f}")]

    def _entry(self, bar: Bar, sn: _Snap, view: PortfolioView) -> list[OrderIntent]:
        px, hi, lo = bar.close, sn.high, sn.low
        up = float(px) > sn.ema
        if up and px > hi:
            side = 1
        elif self.allow_short and not up and px < lo:
            side = -1
        else:
            return []
        dist = self._stop_dist(sn)
        if dist <= 0:
            return []
        room = self.max_total - self._open_notional(view, bar.symbol)
        notional = min(self.risk * self.capital / dist * px, self.max_trade, room)
        qty = self._floor(bar.symbol, notional / px) if notional > 0 else ZERO
        if qty <= 0 or qty * px < self.min_notional:
            return []
        stop = px - side * dist
        self._trades[bar.symbol] = _Trade(side, stop, bar.end_ts)
        return [OrderIntent(bar.symbol, Side.BUY if side > 0 else Side.SELL, qty,
                            tag=f"entry={'long' if side > 0 else 'short'} stop={stop:f} close={px:f}")]
