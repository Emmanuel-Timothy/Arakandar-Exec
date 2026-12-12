"""Pre-trade risk gate. The executor calls check() before EVERY order.

Synchronous, no I/O except the kill-switch sentinel stat. Not thread-safe: the single
executor is the only caller. Fails closed: anything unexpected rejects the order.

Lifecycle the executor must follow:
    d = gate.check(order, mark_price, now)       # approved -> exposure reserved
    if d: send(order) else drop/log
    broker reject / cancel / send failure  -> gate.on_reject_or_cancel(order)
    every fill (IOC: one per order)         -> gate.on_fill(fill)   # releases reservation
    resting order partial fill              -> gate.on_fill(fill, order_done=False)
    state unknown after timeout             -> trip kill switch, call neither hook
    feed ticks for held symbols             -> gate.update_price(symbol, price, ts)
    broker reconciliation                   -> gate.sync_positions(positions)
    trading-day rollover                    -> gate.reset_day(now, day)   (runtime, journaled)
    restart                                 -> restore_state() + journal replay (reconcile.py)
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from decimal import Decimal

from fluyt.config import RiskConfig
from fluyt.models import (
    AssetClass,
    Fill,
    Order,
    OrderType,
    Position,
    RiskDecision,
    Side,
)
from fluyt.risk.kill_switch import KillSwitch

ZERO = Decimal(0)
FLATTEN_STRATEGY = "risk_flatten"


class Code:
    KILL_SWITCH = "kill_switch"
    DAILY_LOSS = "daily_loss_limit"
    INVALID = "invalid_order"
    UNKNOWN_SYMBOL = "unknown_symbol"
    STALE_DATA = "stale_data"
    DUPLICATE = "duplicate"
    CONFLICT = "conflict"
    RATE_LIMIT = "rate_limit"
    PRICE_DEVIATION = "price_deviation"
    ORDER_SIZE = "max_order_notional"
    ASSET_LIMIT = "max_position_asset"
    CLASS_LIMIT = "max_position_class"
    EXPOSURE_LIMIT = "max_total_exposure"
    INTERNAL = "internal_error"


_OK = RiskDecision(True)


def _reject(code: str, reason: str) -> RiskDecision:
    return RiskDecision(False, reason, code)


def _valid_num(x: object) -> bool:
    return isinstance(x, Decimal) and x.is_finite() and x > 0


@dataclass(slots=True)
class _Pending:
    order: Order
    remaining: Decimal


class RiskGate:
    def __init__(self, config: RiskConfig, kill_switch: KillSwitch | None = None) -> None:
        self.cfg = config
        self.kill_switch = kill_switch or KillSwitch(config.kill_switch_file)
        self.positions: dict[str, Position] = {}
        self._pending: dict[str, _Pending] = {}
        self._approved_ids: set[str] = set()
        self._recent: deque[tuple[float, str, Side, Decimal, Decimal | None]] = deque()
        self._order_times: deque[float] = deque()
        self._marks: dict[str, tuple[Decimal, float]] = {}
        self.realized_today: Decimal = ZERO
        self._sod_unrealized: Decimal = ZERO
        self._daily_halt: str | None = None
        self.day: str | None = None  # trading-day key of the last reset_day (persisted)

    # ---------- state ----------

    @property
    def halted(self) -> bool:
        return self.kill_switch.is_tripped or self._daily_halt is not None

    @property
    def halt_reason(self) -> str | None:
        return self.kill_switch.reason or self._daily_halt

    @property
    def daily_loss_hit(self) -> bool:
        return self._daily_halt is not None

    def _mark(self, symbol: str) -> Decimal | None:
        m = self._marks.get(symbol)
        if m is not None:
            return m[0]
        p = self.positions.get(symbol)
        return p.avg_price if p is not None and p.avg_price > 0 else None

    def mark_price(self, symbol: str) -> Decimal | None:
        """Latest mark (or avg entry price if no mark yet) in base currency."""
        return self._mark(symbol)

    def unrealized(self) -> Decimal:
        total = ZERO
        for p in self.positions.values():
            m = self._mark(p.symbol)
            if p.qty and m is not None:
                total += (m - p.avg_price) * p.qty
        return total

    def daily_pnl(self) -> Decimal:
        return self.realized_today + self.unrealized() - self._sod_unrealized

    def _check_daily_loss(self) -> None:
        if self._daily_halt is None:
            pnl = self.daily_pnl()
            if pnl <= -self.cfg.max_daily_loss:
                self._daily_halt = f"daily loss limit hit: pnl={pnl} limit=-{self.cfg.max_daily_loss}"

    def _pending_signed(self, symbol: str) -> Decimal:
        return sum(
            (p.order.side.sign * p.remaining for p in self._pending.values() if p.order.symbol == symbol),
            ZERO,
        )

    def _projected(self, symbol: str) -> Decimal:
        pos = self.positions.get(symbol)
        return (pos.qty if pos else ZERO) + self._pending_signed(symbol)

    # ---------- events ----------

    def update_price(self, symbol: str, price: Decimal, ts: float) -> None:
        if not _valid_num(price):
            return
        prev = self._marks.get(symbol)
        if prev is None or ts >= prev[1]:
            self._marks[symbol] = (price, ts)
        self._check_daily_loss()

    def on_fill(self, fill: Fill, order_done: bool = True) -> None:
        """Apply a fill. order_done=True (IOC default) releases the whole reservation for
        that order; pass False for a resting order that may fill further.
        Raises ValueError on a malformed fill (state untouched): the executor should trip
        the kill switch and reconcile, since positions can no longer be trusted."""
        if not (_valid_num(fill.qty) and _valid_num(fill.price)) or not (
            isinstance(fill.fee, Decimal) and fill.fee.is_finite()
        ):
            raise ValueError(f"malformed fill: {fill!r}")
        pos = self.positions.get(fill.symbol)
        if pos is None:
            pos = self.positions[fill.symbol] = Position(fill.symbol, fill.asset_class)
        delta = fill.side.sign * fill.qty
        if pos.qty == 0 or (pos.qty > 0) == (delta > 0):
            new_qty = pos.qty + delta
            pos.avg_price = (pos.avg_price * abs(pos.qty) + fill.price * fill.qty) / abs(new_qty)
            pos.qty = new_qty
        else:
            closed = min(abs(delta), abs(pos.qty))
            direction = 1 if pos.qty > 0 else -1
            self.realized_today += (fill.price - pos.avg_price) * closed * direction
            new_qty = pos.qty + delta
            if new_qty == 0:
                pos.avg_price = ZERO
            elif (new_qty > 0) != (pos.qty > 0):  # flipped through zero
                pos.avg_price = fill.price
            pos.qty = new_qty
        self.realized_today -= fill.fee
        if fill.symbol not in self._marks:
            self._marks[fill.symbol] = (fill.price, fill.ts)
        p = self._pending.get(fill.client_order_id)
        if p is not None:
            p.remaining -= fill.qty
            if order_done or p.remaining <= 0:
                del self._pending[fill.client_order_id]
        self._check_daily_loss()

    def on_reject_or_cancel(self, order: Order) -> None:
        self._pending.pop(order.client_order_id, None)

    def sync_positions(self, positions: list[Position]) -> None:
        """Replace tracked positions with the broker's view (source of truth)."""
        self.positions = {
            p.symbol: Position(p.symbol, p.asset_class, p.qty, p.avg_price) for p in positions if p.qty != 0
        }
        self._check_daily_loss()

    def reset_day(self, now: float, day: str | None = None,
                  sod_unrealized: Decimal | None = None) -> Decimal:
        """Start a new trading day. Clears the daily-loss halt; never clears the kill switch.
        sod_unrealized is given only when replaying a journaled rollover. Returns the start-of-day
        unrealized PnL used (journaled so a restart rebuilds the same day PnL)."""
        self.realized_today = ZERO
        self._sod_unrealized = self.unrealized() if sod_unrealized is None else sod_unrealized
        self._daily_halt = None
        self.day = day
        return self._sod_unrealized

    def export_state(self) -> dict[str, object]:
        """What survives a restart: positions and today's PnL baseline. Pending reservations do
        not (in-flight orders are reconciled with the broker instead)."""
        return {"day": self.day, "realized_today": str(self.realized_today),
                "sod_unrealized": str(self._sod_unrealized),
                "positions": [{"symbol": p.symbol, "ac": p.asset_class.value, "qty": str(p.qty),
                               "avg": str(p.avg_price)} for p in self.positions.values() if p.qty]}

    def restore_state(self, st: dict[str, object]) -> None:
        """Inverse of export_state. Only at startup, before any order. Re-derives the daily halt."""
        rows = st.get("positions") or []
        assert isinstance(rows, list)
        self.positions = {r["symbol"]: Position(r["symbol"], AssetClass(r["ac"]), Decimal(r["qty"]),
                                                Decimal(r["avg"])) for r in rows}
        self.realized_today = Decimal(str(st.get("realized_today", "0")))
        self._sod_unrealized = Decimal(str(st.get("sod_unrealized", "0")))
        day = st.get("day")
        self.day = None if day is None else str(day)
        self._daily_halt = None
        self._check_daily_loss()

    def flatten_orders(self, now: float) -> list[Order]:
        """Market orders closing every open position. Cancel pending orders first or these
        will be rejected as conflicts. They still go through check()."""
        out: list[Order] = []
        for p in self.positions.values():
            if p.qty == 0:
                continue
            ts = self._marks.get(p.symbol, (ZERO, now))[1]
            out.append(
                Order(
                    client_order_id=f"flatten-{p.symbol}-{int(now * 1000)}",
                    symbol=p.symbol,
                    asset_class=p.asset_class,
                    side=Side.SELL if p.qty > 0 else Side.BUY,
                    qty=abs(p.qty),
                    order_type=OrderType.MARKET,
                    limit_price=None,
                    strategy_id=FLATTEN_STRATEGY,
                    tick_ts=ts,
                    created_ts=now,
                )
            )
        return out

    # ---------- the gate ----------

    def check(self, order: Order, mark_price: Decimal, now: float) -> RiskDecision:
        try:
            d = self._check(order, mark_price, now)
        except Exception as e:  # fail closed on anything unexpected
            return _reject(Code.INTERNAL, f"risk check error: {type(e).__name__}: {e}")
        if d.approved:
            self._reserve(order, now)
        return d

    def _check(self, o: Order, mark: Decimal, now: float) -> RiskDecision:
        cfg = self.cfg
        # Basic validity first so later math is safe.
        sym = cfg.symbols.get(o.symbol)
        if sym is None:
            return _reject(Code.UNKNOWN_SYMBOL, f"{o.symbol} not in configured symbols")
        if sym.asset_class != o.asset_class:
            return _reject(Code.INVALID, f"{o.symbol} asset_class {o.asset_class} != configured {sym.asset_class}")
        if not _valid_num(o.qty):
            return _reject(Code.INVALID, f"qty must be finite Decimal > 0, got {o.qty!r}")
        if not _valid_num(mark):
            return _reject(Code.INVALID, f"mark_price must be finite Decimal > 0, got {mark!r}")
        if o.order_type is OrderType.LIMIT:
            if not _valid_num(o.limit_price):
                return _reject(Code.INVALID, "limit order needs finite Decimal limit_price > 0")
        elif o.limit_price is not None:
            return _reject(Code.INVALID, "market order must not carry limit_price")

        cur = self._projected(o.symbol)
        new = cur + o.side.sign * o.qty
        reducing = abs(new) < abs(cur) and (new == 0 or (new > 0) == (cur > 0))

        # Kill switch.
        if self.kill_switch.is_tripped and not (reducing and cfg.kill_switch_allows_reducing):
            return _reject(Code.KILL_SWITCH, f"kill switch: {self.kill_switch.reason}")

        # Stale / future data.
        age = now - o.tick_ts
        if age > cfg.tick_age_limit(o.asset_class):
            return _reject(Code.STALE_DATA, f"tick age {age:.3f}s > {cfg.tick_age_limit(o.asset_class)}s")
        if age < -cfg.max_clock_skew_s:
            return _reject(Code.STALE_DATA, f"tick_ts {-age:.3f}s in the future")
        self.update_price(o.symbol, mark, o.tick_ts)

        # Daily loss.
        if self._daily_halt is not None and not reducing:
            return _reject(Code.DAILY_LOSS, self._daily_halt)

        # Duplicates / conflicts.
        if o.client_order_id in self._approved_ids:
            return _reject(Code.DUPLICATE, f"client_order_id {o.client_order_id} already used")
        self._expire(now)
        for ts, s, side, q, px in self._recent:
            if s == o.symbol and side == o.side and q == o.qty and px == o.limit_price:
                return _reject(Code.DUPLICATE, f"identical order within {cfg.duplicate_window_s}s")
        for p in self._pending.values():
            if p.order.symbol == o.symbol and p.order.side != o.side:
                return _reject(Code.CONFLICT, f"opposite-side order {p.order.client_order_id} pending")

        # Runaway-loop guard.
        if len(self._order_times) >= cfg.max_orders_per_minute:
            return _reject(Code.RATE_LIMIT, f">= {cfg.max_orders_per_minute} orders in last 60s")

        # Limit price sanity vs mark.
        if o.limit_price is not None:
            dev = abs(o.limit_price - mark) / mark * 100
            if dev > cfg.max_price_deviation_pct:
                return _reject(Code.PRICE_DEVIATION, f"limit {o.limit_price} is {dev:.2f}% from mark {mark}")

        if reducing:
            return _OK

        # Size and exposure limits (conservative price: worst of mark/limit).
        px = max(mark, o.limit_price) if o.limit_price is not None else mark
        notional = o.qty * px
        if notional > cfg.max_order_notional:
            return _reject(Code.ORDER_SIZE, f"order notional {notional} > {cfg.max_order_notional}")
        asset_n = abs(new) * px
        if asset_n > cfg.asset_limit(o.symbol):
            return _reject(Code.ASSET_LIMIT, f"{o.symbol} notional {asset_n} > {cfg.asset_limit(o.symbol)}")
        class_n, total_n = asset_n, asset_n
        for s in self._symbols_held():
            if s == o.symbol:
                continue
            m = self._mark(s)
            q = abs(self._projected(s))
            if not q:
                continue
            if m is None:
                return _reject(Code.INTERNAL, f"no price to value open exposure in {s}")
            n = q * m
            total_n += n
            if self._class_of(s) == o.asset_class:
                class_n += n
        cl = cfg.max_position_notional_per_class[o.asset_class]
        if class_n > cl:
            return _reject(Code.CLASS_LIMIT, f"{o.asset_class} notional {class_n} > {cl}")
        if total_n > cfg.max_total_exposure:
            return _reject(Code.EXPOSURE_LIMIT, f"total exposure {total_n} > {cfg.max_total_exposure}")
        return _OK

    # ---------- helpers ----------

    def _symbols_held(self) -> set[str]:
        return set(self.positions) | {p.order.symbol for p in self._pending.values()}

    def _class_of(self, symbol: str) -> AssetClass:
        if symbol in self.positions:
            return self.positions[symbol].asset_class
        s = self.cfg.symbols.get(symbol)
        if s is not None:
            return s.asset_class
        return next(p.order.asset_class for p in self._pending.values() if p.order.symbol == symbol)

    def _expire(self, now: float) -> None:
        w = self.cfg.duplicate_window_s
        while self._recent and now - self._recent[0][0] > w:
            self._recent.popleft()
        while self._order_times and now - self._order_times[0] >= 60.0:
            self._order_times.popleft()

    def _reserve(self, o: Order, now: float) -> None:
        self._pending[o.client_order_id] = _Pending(o, o.qty)
        self._approved_ids.add(o.client_order_id)
        self._recent.append((now, o.symbol, o.side, o.qty, o.limit_price))
        self._order_times.append(now)
