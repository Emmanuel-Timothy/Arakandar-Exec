"""Range trading on one FX pair (designed for EUR/GBP), with optional Fibonacci, turning-point and trailing /
basket exits. Works on DAILY closes; fed intraday bars it builds the days itself and checks exits every bar.

Base rule (always on):
  z      = (close - mean) / stdev of the last `window` daily closes.
  entry  = the day z first crosses beyond +-entry_z: buy below the mean, sell above it. One position, never added to.
  target = the mean at the signal. Stop = stop_sd stdevs beyond the signal close. Time exit after max_hold_days.
  size   = capital x risk_per_trade / stop distance (%), capped at max_notional, rounded DOWN to lot.
Switches (all off by default; research/fx_ideas/combo_report.py compares them):
  fib            enter only if the close is within fib_tol of the 38.2 / 50 / 61.8% level of the fib_window-day range
                 (fib_tol is a fraction of that range).
  reversal       do not enter on the crossing: wait until price has turned back reversal_sd x (stdev of daily changes)
                 from its extreme (at most reversal_wait_days, and only while the mean is still ahead).
  trailing       once 80% of the way to the target, drop the target, lock in 50% of the way, then step the stop up
                 (the friend's EA: start 80, lock 50, target 100 points). Never loosened.
  take_profit_pct  close when open profit reaches this fraction of capital (the EA's basket take-profit).
Deliberately NOT here: the EA's growing lots and averaging down.

Price source: bars arrive in the account currency, so EURGBP bars in a USD account are EURGBP x GBPUSD, i.e. EUR/USD, not
the pair's own price. Live, set legs: [EURUSD, GBPUSD]; the strategy then uses EURUSD / GBPUSD and only sends its orders on
`symbol`. Without legs it reads `symbol`'s own bars (right when the quote currency converts at a fixed rate: backtests).

Limits: exits are checked on completed bars and sent as MARKET orders; there is no stop order at the broker, so a gap can cost
more than planned. After a restart with an open position, stop and target are re-set from current prices; if there is not
enough history to do that the position is closed. `symbol` must not be traded by another strategy or by hand.
"""
from __future__ import annotations

import math
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal

from fluyt.models import Side
from fluyt.strategy.base import ZERO, Bar, OrderIntent, PortfolioView, Strategy

FIB_LEVELS = (0.382, 0.5, 0.618)
TRAIL_START, TRAIL_LOCK = 0.8, 0.5  # fractions of entry -> target
DAY_S = 86400.0


@dataclass(slots=True)
class _Plan:
    side: int  # +1 long, -1 short
    entry: float
    stop: float
    target: float
    dist: float  # entry -> target, > 0
    age: int = 0  # days held
    trailing: bool = False
    exiting: str = ""  # reason; keeps asking until flat


def near_fib(closes: Sequence[float], tol: float) -> bool:
    lo, hi = min(closes), max(closes)
    return hi > lo and any(abs((closes[-1] - lo) / (hi - lo) - f) <= tol for f in FIB_LEVELS)


class RangeCombo(Strategy):
    def __init__(self, symbol: str = "EURGBP", legs: Sequence[str] | None = None, capital: str | Decimal = "10000",
                 risk_per_trade: float = 0.005, max_notional: str | Decimal | None = None, lot: str | Decimal = "1000",
                 window: int = 50, entry_z: float = 2.0, stop_sd: float = 3.0, max_hold_days: int = 50,
                 fib: bool = False, fib_window: int = 250, fib_tol: float = 0.05,
                 reversal: bool = False, reversal_sd: float = 1.0, reversal_wait_days: int = 20,
                 trailing: bool = False, take_profit_pct: float | None = None,
                 day_end_hour_utc: int = 20, strategy_id: str = "rng") -> None:
        def pos_int(name: str, v: object, lo: int = 1) -> None:
            if not isinstance(v, int) or isinstance(v, bool) or v < lo:
                raise ValueError(f"{name} must be an integer >= {lo}, got {v!r}")

        def pos_num(name: str, v: object, hi: float = math.inf) -> None:
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not 0 < v <= hi or v == math.inf:
                raise ValueError(f"{name} must be in (0, {hi}], got {v!r}")

        self.capital, self.lot = Decimal(str(capital)), Decimal(str(lot))
        self.max_notional = None if max_notional is None else Decimal(str(max_notional))
        for n, d in (("capital", self.capital), ("lot", self.lot), ("max_notional", self.max_notional)):
            if d is not None and not (d.is_finite() and d > 0):
                raise ValueError(f"{n} must be > 0, got {d}")
        pos_int("window", window, 5), pos_int("max_hold_days", max_hold_days), pos_int("fib_window", fib_window, 5)
        pos_int("reversal_wait_days", reversal_wait_days)
        pos_num("risk_per_trade", risk_per_trade, 0.02), pos_num("entry_z", entry_z), pos_num("stop_sd", stop_sd)
        pos_num("fib_tol", fib_tol, 0.5), pos_num("reversal_sd", reversal_sd)
        if take_profit_pct is not None:
            pos_num("take_profit_pct", take_profit_pct, 1.0)
        if not all(isinstance(b, bool) for b in (fib, reversal, trailing)):
            raise ValueError("fib, reversal and trailing must be true or false")
        if isinstance(day_end_hour_utc, bool) or not isinstance(day_end_hour_utc, int) or not 0 <= day_end_hour_utc <= 23:
            raise ValueError(f"day_end_hour_utc must be 0..23, got {day_end_hour_utc!r}")
        if not isinstance(symbol, str) or not symbol:
            raise ValueError("symbol must be a non-empty string")
        lg = None if legs is None else tuple(legs)
        if lg is not None and (len(lg) != 2 or lg[0] == lg[1] or not all(isinstance(x, str) and x for x in lg) or symbol in lg):
            raise ValueError(f"legs must be two different symbols other than {symbol}, got {legs!r}")
        self.symbol, self.legs, self.strategy_id = symbol, lg, strategy_id
        self.symbols = lg or (symbol,)
        self.risk, self.window, self.entry_z, self.stop_sd = risk_per_trade, window, entry_z, stop_sd
        self.max_hold, self.fib, self.fib_window, self.fib_tol = max_hold_days, fib, fib_window, fib_tol
        self.reversal, self.reversal_sd, self.reversal_wait = reversal, reversal_sd, reversal_wait_days
        self.trailing, self.take_profit_pct, self.day_end = trailing, take_profit_pct, day_end_hour_utc
        self._closes: deque[float] = deque(maxlen=max(window + 1, fib_window if fib else 0))
        self._last_end: dict[str, float] = {}
        self._px: dict[str, tuple[float, float]] = {}  # leg -> (end_ts, close)
        self._own_px = 0.0
        self._day: int | None = None  # day being built from intraday bars
        self._day_close = 0.0
        self.plan: _Plan | None = None
        self._armed: tuple[int, float, int] | None = None  # reversal: side, extreme, days waited

    # ---- prices -> daily closes -------------------------------------------------------------------
    def _price(self, bar: Bar) -> float | None:
        """The pair's price at this bar's close; None for unknown, repeated or half-complete (one leg only) bars."""
        if bar.symbol not in self.symbols or bar.end_ts <= self._last_end.get(bar.symbol, -math.inf):
            return None
        self._last_end[bar.symbol] = bar.end_ts
        if self.legs is None:
            self._own_px = float(bar.close)
            return self._own_px
        self._px[bar.symbol] = (bar.end_ts, float(bar.close))
        a, b = (self._px.get(s) for s in self.legs)
        return a[1] / b[1] if a and b and a[0] == b[0] else None

    def _new_days(self, bar: Bar, px: float) -> list[float]:
        """Daily closes completed by this bar (usually none for intraday bars). A day ends at day_end_hour_utc; the weekend
        belongs to Monday, so there is no thin Sunday bar."""
        if bar.end_ts - bar.start_ts >= DAY_S:
            self._day = None
            return [px]
        shifted = bar.end_ts - self.day_end * 3600.0
        day = math.ceil(shifted / DAY_S)
        while (day + 3) % 7 >= 5:  # epoch day 0 = Thursday; Saturday and Sunday roll into Monday
            day += 1
        out = [self._day_close] if self._day is not None and day != self._day else []
        self._day, self._day_close = day, px
        if shifted % DAY_S == 0 and day == shifted // DAY_S:  # a weekday cut (a weekend one was moved to Monday)
            out.append(px)
            self._day = None
        return out

    def warm_up(self, bars: Sequence[Bar]) -> None:
        for b in bars:
            px = self._price(b)
            if px is not None:
                self._closes.extend(self._new_days(b, px))

    def _stats(self) -> tuple[float, float] | None:
        """Mean and sample stdev of the last `window` closes."""
        if len(self._closes) < self.window:
            return None
        xs = list(self._closes)[-self.window:]
        m = sum(xs) / len(xs)
        sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))
        return (m, sd) if sd > 0 else None

    # ---- decisions --------------------------------------------------------------------------------
    def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        px = self._price(bar)
        if px is None:
            return []
        pos = view.position(self.symbol)
        closed = self._new_days(bar, px)
        signal = 0
        for c in closed:
            before = self._stats()
            prev = self._closes[-1] if self._closes else None
            self._closes.append(c)
            signal = self._signal(before, prev)
        if pos != 0:
            self._armed = None
            return self._manage(pos, px, len(closed))
        self.plan = None  # flat: exited, or the entry was rejected (never chased)
        return self._enter(signal, px) if signal else []

    def _signal(self, before: tuple[float, float] | None, prev: float | None) -> int:
        """+1 / -1 when today's close is an entry, else 0. Uses closes up to and including today."""
        now, c = self._stats(), self._closes[-1]
        if now is None or before is None or prev is None:
            return 0
        z, z0 = (c - now[0]) / now[1], (prev - before[0]) / before[1]
        cross = 1 if z < -self.entry_z <= z0 else -1 if z > self.entry_z >= z0 else 0
        if self.reversal:
            cross = self._turned(cross, c, now[0])
        if cross and self.fib and (len(self._closes) < self.fib_window
                                   or not near_fib(list(self._closes)[-self.fib_window:], self.fib_tol)):
            return 0
        return cross

    def _turned(self, cross: int, c: float, mean: float) -> int:
        if cross:
            self._armed = (cross, c, 0)
            return 0
        if self._armed is None:
            return 0
        side, ext, n = self._armed
        ext, n = (min(ext, c) if side > 0 else max(ext, c)), n + 1
        if n > self.reversal_wait or side * (mean - c) <= 0:
            self._armed = None
            return 0
        self._armed = (side, ext, n)
        xs = list(self._closes)[-self.window:]
        ds = [b - a for a, b in zip(xs, xs[1:])]
        m = sum(ds) / len(ds)
        sd = math.sqrt(sum((d - m) ** 2 for d in ds) / (len(ds) - 1))
        if side * (c - ext) < self.reversal_sd * sd or sd == 0:
            return 0
        self._armed = None
        return side

    def _make_plan(self, side: int, px: float) -> _Plan | None:
        st = self._stats()
        if st is None or side * (st[0] - px) <= 0:
            return None
        return _Plan(side, px, px - side * self.stop_sd * st[1], st[0], side * (st[0] - px))

    def _enter(self, side: int, px: float) -> list[OrderIntent]:
        plan = self._make_plan(side, px)
        if plan is None or plan.stop <= 0:
            return []
        notional = self.capital * Decimal(repr(self.risk * px / abs(px - plan.stop)))
        if self.max_notional is not None:
            notional = min(notional, self.max_notional)
        qty = (notional / self._usd_per_unit() / self.lot).to_integral_value(ROUND_DOWN) * self.lot
        if qty <= ZERO:
            return []  # account too small for one lot at this risk: do not trade
        self.plan = plan
        return [OrderIntent(self.symbol, Side.BUY if side > 0 else Side.SELL, qty,
                            tag=f"range entry px={px:.5f} stop={plan.stop:.5f} target={plan.target:.5f}")]

    def _usd_per_unit(self) -> Decimal:
        """Account-currency price of one unit of the pair's base currency."""
        if self.legs is not None:
            return Decimal(repr(self._px[self.legs[0]][1]))
        return Decimal(repr(self._own_px))

    def _manage(self, pos: Decimal, px: float, days: int) -> list[OrderIntent]:
        side = 1 if pos > 0 else -1
        p = self.plan
        if p is None or p.side != side:  # restart (or a position this instance did not open)
            p = self._make_plan(side, px)
            if p is None:  # no history to place a stop, or already past the mean
                p = _Plan(side, px, px, px, 0.0, exiting="adopted position without a valid plan")
            self.plan = p
        p.age += days
        if not p.exiting:
            p.exiting = self._exit_reason(p, pos, px)
        if not p.exiting:
            return []
        return [OrderIntent(self.symbol, Side.SELL if pos > 0 else Side.BUY, abs(pos), tag=f"range exit: {p.exiting}")]

    def _exit_reason(self, p: _Plan, pos: Decimal, px: float) -> str:
        s = p.side
        if s * (px - p.stop) <= 0:
            return "trailing stop" if p.trailing else "stop"
        if self.take_profit_pct is not None:
            profit = float(abs(pos) * self._usd_per_unit()) * s * (px - p.entry) / px
            if profit >= self.take_profit_pct * float(self.capital):
                return "profit target"
        if self.trailing and s * (px - p.entry) >= TRAIL_START * p.dist:
            if not p.trailing:
                p.trailing, p.stop = True, p.entry + s * TRAIL_LOCK * p.dist
            while s * (px - p.stop) > TRAIL_START * p.dist:
                p.stop += s * TRAIL_LOCK * p.dist
        if not p.trailing and s * (px - p.target) >= 0:
            return "target (mean)"
        return "time limit" if p.age >= self.max_hold else ""
