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

Quote-currency P&L (quote_pnl_symbols, e.g. USD/JPY, AUD/JPY): all limits and notionals stay in
base currency, but P&L is computed in the instrument's QUOTE currency and converted at the current
rate: realized = (exit_q - avg_q) x qty x rate at the fill, unrealized = (mark_q - avg_q) x qty x
latest rate. Valuing only the base leg would read USD/JPY P&L as zero and miss the yen move on
AUD/JPY. Fills for these symbols must carry quote_price (else ValueError -> kill switch); marks
carry it via update_price(..., quote_price) from the price book.

Entry guards (never block a reducing order, never make the gate `halted`):
  reduce-only       config reduce_only, risk.reduce_only_file present, or set_reduce_only()
  exit cooldown     no new entry in a symbol for cooldown_after_exit_s after its position closed
  loss-streak pause no new entry anywhere for loss_streak_pause_s after max_consecutive_losses
                    losing round trips in a row (fees included)
  news blackout     no new entry in a symbol while a scheduled high-impact event touching one of
                    its currencies is near (`blackout`, fluyt.news.EventCalendar; config news:).
                    The calendar is in memory; refreshing it is a separate async task, so check()
                    never waits on the network. A blackout lookup that raises blocks the entry
                    (fail closed) but never a reducing order.
Shorts and margin (perps, e.g. Binance USD-M):
  shorts            a non-reducing order leaving a negative position needs risk.symbols.<S>
                    allow_short (default: yes, except crypto without `leverage`, i.e. spot).
  reduce_only flag  Order.reduce_only that would not shrink the position is rejected.
  liquidation       symbols with `leverage` (exchange leverage; needs risk.margin and
                    risk.leverage with require_broker_equity) may add to an open position only with
                    exchange liquidation prices (update_liquidation, from the reconciler) no older
                    than margin.max_liquidation_age_s and the position at least
                    min_liquidation_distance_pct away from its liquidation price. Exits always pass.
Effective leverage (risk.leverage; the broker's own maximum, e.g. 100x, plays no part):
  cap               a non-reducing order is rejected when gross notional of all positions, pending
                    orders and the order itself / equity > max_effective_leverage (default 1.5).
  equity            capital + realized P&L since the state began + unrealized P&L, or the broker's
                    equity (update_account, from the reconciler) when that is lower and fresh. With
                    require_broker_equity, no fresh broker snapshot -> no new entries.
  margin level      broker margin level below min_margin_level_pct -> no new entries.
  Exits always pass, so a leverage that drifted up after losses is never "trapped".
Cooldown and streak are driven by fill timestamps, so journal replay rebuilds them exactly and
export_state carries them across compaction. Order times (rate limits) come back the same way
from the journal's intent records (note_order).
"""
from __future__ import annotations

from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from fluyt.config import RiskConfig
from fluyt.models import (
    AccountState,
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


class Blackout(Protocol):
    def reason(self, symbol: str, asset_class: AssetClass, now: float) -> str | None: ...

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
    STRATEGY_RATE_LIMIT = "strategy_rate_limit"
    REDUCE_ONLY = "reduce_only"
    COOLDOWN = "cooldown"
    LOSS_STREAK = "loss_streak_pause"
    NEWS_BLACKOUT = "news_blackout"
    PRICE_DEVIATION = "price_deviation"
    NOT_REDUCING = "reduce_only_not_reducing"
    SHORT_NOT_ALLOWED = "short_not_allowed"
    LIQUIDATION_DATA = "liquidation_data"
    LIQUIDATION = "liquidation_distance"
    EFFECTIVE_LEVERAGE = "max_effective_leverage"
    ACCOUNT_DATA = "account_data"
    MARGIN_LEVEL = "margin_level"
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
    def __init__(self, config: RiskConfig, kill_switch: KillSwitch | None = None,
                 quote_pnl_symbols: Iterable[str] = (), blackout: Blackout | None = None) -> None:
        self.cfg = config
        self.blackout = blackout  # news calendar; None = no news awareness
        self.quote_pnl_symbols = frozenset(quote_pnl_symbols)
        self._qavg: dict[str, Decimal] = {}  # quote-ccy average entry, quote_pnl_symbols only
        self._qmarks: dict[str, tuple[Decimal, Decimal, float]] = {}  # quote mark, quote->base rate, ts
        self.kill_switch = kill_switch or KillSwitch(config.kill_switch_file)
        self.positions: dict[str, Position] = {}
        self._pending: dict[str, _Pending] = {}
        self._approved_ids: set[str] = set()
        self._recent: deque[tuple[float, str, Side, Decimal, Decimal | None]] = deque()
        self._order_times: deque[float] = deque()
        self._strategy_times: dict[str, deque[float]] = {}
        self._reduce_only: str | None = "config reduce_only: true" if config.reduce_only else None
        self._cooldown_until: dict[str, float] = {}  # symbol -> epoch s (exit cooldown)
        self._trade_pnl: dict[str, Decimal] = {}  # symbol -> realized P&L of the open round trip
        self.loss_streak = 0  # consecutive losing round trips
        self._paused_until = 0.0
        self._pause_note = ""
        self._marks: dict[str, tuple[Decimal, float]] = {}
        self.realized_today: Decimal = ZERO
        self.realized_total: Decimal = ZERO  # since the state began (persisted): leverage equity
        self._account: AccountState | None = None  # broker snapshot (not persisted)
        self._sod_unrealized: Decimal = ZERO
        self._daily_halt: str | None = None
        self.day: str | None = None  # trading-day key of the last reset_day (persisted)
        self._liq: tuple[dict[str, Decimal], float] | None = None  # exchange liquidation prices, ts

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

    @property
    def reduce_only_reason(self) -> str | None:
        """Why only reducing orders may pass right now, or None. Stats the file each call."""
        if self._reduce_only is not None:
            return self._reduce_only
        f = self.cfg.reduce_only_file
        return f"reduce-only file {f}" if f is not None and f.exists() else None

    def set_reduce_only(self, reason: str | None) -> None:
        """Turn in-process reduce-only on (reason) or off (None). Does not delete the file and
        cannot override config reduce_only: true."""
        if reason is None and self.cfg.reduce_only:
            return
        self._reduce_only = reason

    def pause_reason(self, now: float) -> str | None:
        """Loss-streak pause in force at `now`, or None."""
        if now < self._paused_until:
            return f"{self._pause_note}; new entries paused for {self._paused_until - now:.0f}s more"
        return None

    def news_reason(self, symbol: str, asset_class: AssetClass, now: float) -> str | None:
        """News blackout for a new entry in symbol at now, or None. Fails closed."""
        if self.blackout is None:
            return None
        try:
            return self.blackout.reason(symbol, asset_class, now)
        except Exception as e:  # noqa: BLE001 - unknown calendar state: no new entries
            return f"news calendar error: {type(e).__name__}: {e}"

    def update_liquidation(self, prices: dict[str, Decimal], ts: float) -> None:
        """Exchange liquidation prices (base currency) of open leveraged positions, from the
        reconciler. Not persisted: after a restart adding to a position waits for the first read."""
        self._liq = ({s: p for s, p in prices.items() if _valid_num(p)}, ts)

    def liquidation_distance_pct(self, symbol: str) -> Decimal | None:
        """How far (% of mark) the mark can move against the position before the exchange's
        liquidation price; 0 if already beyond it. None: no position, liquidation price or mark."""
        p = self.positions.get(symbol)
        liq = self._liq[0].get(symbol) if self._liq is not None else None
        mark = self._mark(symbol)
        if p is None or not p.qty or liq is None or mark is None or mark <= 0:
            return None
        d = (mark - liq) / mark if p.qty > 0 else (liq - mark) / mark
        return max(ZERO, d * 100)

    def update_account(self, acct: AccountState) -> None:
        """Broker equity / margin snapshot (reconciler, off the order path). Ignored if malformed."""
        if isinstance(acct.equity, Decimal) and acct.equity.is_finite():
            self._account = acct

    def _fresh_account(self, now: float) -> AccountState | None:
        lc, a = self.cfg.leverage, self._account
        if lc is None or a is None or now - a.ts > lc.max_account_age_s:
            return None
        return a

    def equity(self, now: float) -> Decimal | None:
        """Equity the leverage cap divides by (see module doc). None when risk.leverage is off."""
        lc = self.cfg.leverage
        if lc is None:
            return None
        own = lc.capital + self.realized_total + self.unrealized()
        a = self._fresh_account(now)
        return min(own, a.equity) if a is not None else own

    def gross_notional(self) -> Decimal:
        """Gross notional of open positions at their marks (pending orders not included)."""
        total = ZERO
        for s, p in self.positions.items():
            m = self._mark(s)
            if p.qty and m is not None:
                total += abs(p.qty) * m
        return total

    def effective_leverage(self, now: float) -> Decimal | None:
        """Gross open notional / equity; None when off; Infinity when equity <= 0 with exposure."""
        eq = self.equity(now)
        if eq is None:
            return None
        g = self.gross_notional()
        if eq <= 0:
            return Decimal("Infinity") if g else ZERO
        return g / eq

    def leverage_status(self, now: float) -> dict[str, object] | None:
        """For the monitor: effective leverage, equity, broker margin level, snapshot age."""
        lc = self.cfg.leverage
        if lc is None:
            return None
        a = self._account
        return {"leverage": self.effective_leverage(now), "max": lc.max_effective_leverage,
                "equity": self.equity(now),
                "margin_level_pct": a.margin_level_pct if a is not None else None,
                "stop_out_level_pct": a.stop_out_level_pct if a is not None else None,
                "account_age_s": None if a is None else now - a.ts,
                "account_fresh": self._fresh_account(now) is not None,
                "require_broker_equity": lc.require_broker_equity,
                "margin_alert_level_pct": lc.margin_alert_level_pct}

    def cooldown_left(self, symbol: str, now: float) -> float:
        return max(0.0, self._cooldown_until.get(symbol, 0.0) - now)

    def note_order(self, strategy_id: str, ts: float) -> None:
        """Count an order sent at ts toward the rate limits (approvals; journal replay)."""
        self._order_times.append(ts)
        if strategy_id != FLATTEN_STRATEGY:
            self._strategy_times.setdefault(strategy_id, deque()).append(ts)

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
            if p.symbol in self.quote_pnl_symbols:
                qm, qa = self._qmarks.get(p.symbol), self._qavg.get(p.symbol)
                if p.qty and qm is not None and qa is not None:  # no quote mark yet: 0, like below
                    total += (qm[0] - qa) * p.qty * qm[1]
                continue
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

    def update_price(self, symbol: str, price: Decimal, ts: float,
                     quote_price: Decimal | None = None) -> None:
        if not _valid_num(price):
            return
        prev = self._marks.get(symbol)
        if prev is None or ts >= prev[1]:
            self._marks[symbol] = (price, ts)
        if symbol in self.quote_pnl_symbols and _valid_num(quote_price):
            assert quote_price is not None
            qprev = self._qmarks.get(symbol)
            if qprev is None or ts >= qprev[2]:
                self._qmarks[symbol] = (quote_price, price / quote_price, ts)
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
        qt = fill.symbol in self.quote_pnl_symbols
        qp, rate = ZERO, ZERO
        if qt:
            if not _valid_num(fill.quote_price):
                raise ValueError(f"fill for {fill.symbol} needs quote_price (quote-currency P&L): {fill!r}")
            assert fill.quote_price is not None
            qp, rate = fill.quote_price, fill.price / fill.quote_price
        pos = self.positions.get(fill.symbol)
        if pos is None:
            pos = self.positions[fill.symbol] = Position(fill.symbol, fill.asset_class)
        old_qty, realized_before = pos.qty, self.realized_today
        delta = fill.side.sign * fill.qty
        if pos.qty == 0 or (pos.qty > 0) == (delta > 0):
            new_qty = pos.qty + delta
            pos.avg_price = (pos.avg_price * abs(pos.qty) + fill.price * fill.qty) / abs(new_qty)
            if qt:
                self._qavg[fill.symbol] = (self._qavg.get(fill.symbol, ZERO) * abs(pos.qty)
                                           + qp * fill.qty) / abs(new_qty)
            pos.qty = new_qty
        else:
            closed = min(abs(delta), abs(pos.qty))
            direction = 1 if pos.qty > 0 else -1
            if qt:
                qa = self._qavg.get(fill.symbol)
                if qa is None:  # position without a quote-ccy entry (cannot happen via on_fill)
                    raise ValueError(f"{fill.symbol}: no quote-currency entry price to compute P&L")
                self.realized_today += (qp - qa) * closed * direction * rate
            else:
                self.realized_today += (fill.price - pos.avg_price) * closed * direction
            new_qty = pos.qty + delta
            if new_qty == 0:
                pos.avg_price = ZERO
                self._qavg.pop(fill.symbol, None)
            elif (new_qty > 0) != (pos.qty > 0):  # flipped through zero
                pos.avg_price = fill.price
                if qt:
                    self._qavg[fill.symbol] = qp
            pos.qty = new_qty
        self.realized_today -= fill.fee
        self.realized_total += self.realized_today - realized_before
        self._track_trade(fill.symbol, old_qty, pos.qty, self.realized_today - realized_before, fill.ts,
                          fill.price)
        if fill.symbol not in self._marks:
            self._marks[fill.symbol] = (fill.price, fill.ts)
        if qt and fill.symbol not in self._qmarks:
            self._qmarks[fill.symbol] = (qp, rate, fill.ts)
        p = self._pending.get(fill.client_order_id)
        if p is not None:
            p.remaining -= fill.qty
            if order_done or p.remaining <= 0:
                del self._pending[fill.client_order_id]
        self._check_daily_loss()

    def _track_trade(self, symbol: str, old: Decimal, new: Decimal, pnl: Decimal, ts: float,
                     price: Decimal) -> None:
        """Round-trip bookkeeping for the exit cooldown and the loss-streak pause. A position worth
        at most flat_dust_notional counts as flat: an exit that leaves fee dust (Binance takes the buy
        fee in the coin, so the strategy sells qty - fee) still closes the round trip."""
        dust = self.cfg.flat_dust_notional

        def flat(q: Decimal) -> bool:
            return q == 0 or abs(q) * price <= dust

        self._trade_pnl[symbol] = self._trade_pnl.get(symbol, ZERO) + pnl
        if flat(old) or (not flat(new) and (new > 0) == (old > 0)):
            return  # opened or still the same round trip
        trade = self._trade_pnl.pop(symbol)
        if not flat(new):  # flipped through zero: the rest starts a new round trip
            self._trade_pnl[symbol] = ZERO
        cfg = self.cfg
        if cfg.cooldown_after_exit_s:
            self._cooldown_until[symbol] = max(self._cooldown_until.get(symbol, 0.0),
                                               ts + cfg.cooldown_after_exit_s)
        if trade >= 0:
            self.loss_streak = 0
            return
        self.loss_streak += 1
        if cfg.max_consecutive_losses and self.loss_streak >= cfg.max_consecutive_losses:
            if ts + cfg.loss_streak_pause_s > self._paused_until:
                self._paused_until = ts + cfg.loss_streak_pause_s
                self._pause_note = f"{self.loss_streak} losing trades in a row (last {symbol} {trade})"
            self.loss_streak = 0

    def on_reject_or_cancel(self, order: Order) -> None:
        self._pending.pop(order.client_order_id, None)

    def sync_positions(self, positions: list[Position]) -> None:
        """Replace tracked positions with the broker's view (source of truth). Quote-currency
        entry prices are kept only for symbols whose quantity did not change."""
        old = self.positions
        self._qavg = {s: a for s, a in self._qavg.items()
                      if any(p.symbol == s and s in old and p.qty == old[s].qty for p in positions)}
        self._trade_pnl = {s: v for s, v in self._trade_pnl.items()
                           if any(p.symbol == s and s in old and p.qty == old[s].qty for p in positions)}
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
                "realized_total": str(self.realized_total),
                "sod_unrealized": str(self._sod_unrealized),
                "cooldowns": dict(self._cooldown_until), "loss_streak": self.loss_streak,
                "paused_until": self._paused_until, "pause_note": self._pause_note,
                "trade_pnl": {s: str(v) for s, v in self._trade_pnl.items()},
                "order_times": list(self._order_times)[-self.cfg.max_orders_per_minute:],
                "strategy_times": {k: list(v) for k, v in self._strategy_times.items() if v},
                "positions": [{"symbol": p.symbol, "ac": p.asset_class.value, "qty": str(p.qty),
                               "avg": str(p.avg_price),
                               **({"qavg": str(self._qavg[p.symbol])} if p.symbol in self._qavg else {})}
                              for p in self.positions.values() if p.qty]}

    def restore_state(self, st: dict[str, object]) -> None:
        """Inverse of export_state. Only at startup, before any order. Re-derives the daily halt."""
        rows = st.get("positions") or []
        assert isinstance(rows, list)
        self.positions = {r["symbol"]: Position(r["symbol"], AssetClass(r["ac"]), Decimal(r["qty"]),
                                                Decimal(r["avg"])) for r in rows}
        self._qavg = {r["symbol"]: Decimal(r["qavg"]) for r in rows if r.get("qavg") is not None}
        missing = sorted(s for s in self.positions if s in self.quote_pnl_symbols and s not in self._qavg)
        if missing:  # e.g. a snapshot from before quote-currency P&L: cannot value it, refuse
            raise ValueError(f"saved positions lack a quote-currency entry price: {missing}")
        self.realized_today = Decimal(str(st.get("realized_today", "0")))
        self.realized_total = Decimal(str(st.get("realized_total", "0")))
        self._sod_unrealized = Decimal(str(st.get("sod_unrealized", "0")))
        day = st.get("day")
        self.day = None if day is None else str(day)
        cd = st.get("cooldowns") or {}
        assert isinstance(cd, dict)
        self._cooldown_until = {str(k): float(v) for k, v in cd.items()}
        self.loss_streak = int(st.get("loss_streak", 0))  # type: ignore[call-overload]
        self._paused_until = float(st.get("paused_until", 0.0))  # type: ignore[arg-type]
        self._pause_note = str(st.get("pause_note", ""))
        tp = st.get("trade_pnl") or {}
        assert isinstance(tp, dict)
        self._trade_pnl = {str(k): Decimal(str(v)) for k, v in tp.items()}
        ot = st.get("order_times") or []
        assert isinstance(ot, list)
        self._order_times = deque(float(t) for t in ot)
        stt = st.get("strategy_times") or {}
        assert isinstance(stt, dict)
        self._strategy_times = {str(k): deque(float(t) for t in v) for k, v in stt.items()}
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
                    reduce_only=True,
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
        if o.reduce_only and not reducing:
            return _reject(Code.NOT_REDUCING, f"reduce_only order would not shrink {o.symbol} "
                                              f"position {cur} (after pending orders)")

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

        # Entry guards: reduce-only, loss-streak pause, per-symbol exit cooldown, news blackout.
        if not reducing:
            ro = self.reduce_only_reason
            if ro is not None:
                return _reject(Code.REDUCE_ONLY, f"reduce-only: {ro}")
            pr = self.pause_reason(now)
            if pr is not None:
                return _reject(Code.LOSS_STREAK, pr)
            left = self.cooldown_left(o.symbol, now)
            if left > 0:
                return _reject(Code.COOLDOWN, f"{o.symbol} exit cooldown: {left:.0f}s left")
            nb = self.news_reason(o.symbol, o.asset_class, now)
            if nb is not None:
                return _reject(Code.NEWS_BLACKOUT, nb)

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
        if o.strategy_id != FLATTEN_STRATEGY:
            lim = cfg.strategy_rate_limit(o.strategy_id)
            if len(self._strategy_times.get(o.strategy_id, ())) >= lim:
                return _reject(Code.STRATEGY_RATE_LIMIT,
                               f"strategy {o.strategy_id}: >= {lim} orders in last 60s")

        # Limit price sanity vs mark.
        if o.limit_price is not None:
            dev = abs(o.limit_price - mark) / mark * 100
            if dev > cfg.max_price_deviation_pct:
                return _reject(Code.PRICE_DEVIATION, f"limit {o.limit_price} is {dev:.2f}% from mark {mark}")

        if reducing:
            return _OK

        # Shorts only where the venue can short (margin/perps/CFDs), never by accident on spot.
        if new < 0 and not cfg.short_allowed(o.symbol):
            return _reject(Code.SHORT_NOT_ALLOWED, f"{o.symbol}: short positions not allowed "
                                                   f"(position would be {new})")

        # Size and exposure limits (conservative price: worst of mark/limit).
        px = max(mark, o.limit_price) if o.limit_price is not None else mark
        notional = o.qty * px
        cap = cfg.order_limit(o.symbol)
        if notional > cap:
            return _reject(Code.ORDER_SIZE, f"order notional {notional} > {cap}")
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
        if sym.leverage is not None and cur:
            d = self._check_liquidation(o.symbol, now)
            if not d:
                return d
        if cfg.leverage is not None:
            return self._check_leverage(total_n, now)
        return _OK

    def _check_liquidation(self, symbol: str, now: float) -> RiskDecision:
        """Adding to an open leveraged position: fresh exchange liquidation price, and the position
        at least margin.min_liquidation_distance_pct from it."""
        mc = self.cfg.margin
        assert mc is not None  # RiskConfig validation: leverage requires margin
        if self._liq is None or now - self._liq[1] > mc.max_liquidation_age_s:
            age = "none yet" if self._liq is None else f"{now - self._liq[1]:.0f}s old"
            return _reject(Code.LIQUIDATION_DATA, f"{symbol}: no fresh liquidation prices ({age}, "
                                                  f"max {mc.max_liquidation_age_s}s): no adding")
        dist = self.liquidation_distance_pct(symbol)
        if dist is not None and dist < mc.min_liquidation_distance_pct:
            return _reject(Code.LIQUIDATION, f"{symbol} is {dist:.1f}% from liquidation "
                                             f"(< {mc.min_liquidation_distance_pct}%): no adding")
        return _OK

    def _check_leverage(self, gross: Decimal, now: float) -> RiskDecision:
        """New entries: gross notional after this order / equity within max_effective_leverage,
        whatever leverage the broker would allow; plus broker equity / margin level checks."""
        lc = self.cfg.leverage
        assert lc is not None
        a = self._fresh_account(now)
        if a is None and lc.require_broker_equity:
            age = "none yet" if self._account is None else f"{now - self._account.ts:.0f}s old"
            return _reject(Code.ACCOUNT_DATA, f"no fresh broker equity ({age}, max {lc.max_account_age_s}s)")
        if a is not None and a.margin_level_pct is not None and a.margin_level_pct < lc.min_margin_level_pct:
            return _reject(Code.MARGIN_LEVEL, f"broker margin level {a.margin_level_pct:.0f}% < "
                                              f"{lc.min_margin_level_pct}%: no new entries")
        eq = self.equity(now)
        assert eq is not None
        if eq <= 0:
            return _reject(Code.EFFECTIVE_LEVERAGE, f"equity {eq} <= 0")
        lev = gross / eq
        if lev > lc.max_effective_leverage:
            return _reject(Code.EFFECTIVE_LEVERAGE,
                           f"effective leverage {lev:.2f}x > {lc.max_effective_leverage}x "
                           f"(gross notional {gross:.2f} / equity {eq:.2f})")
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
        for sid in list(self._strategy_times):
            q = self._strategy_times[sid]
            while q and now - q[0] >= 60.0:
                q.popleft()
            if not q:
                del self._strategy_times[sid]

    def _reserve(self, o: Order, now: float) -> None:
        self._pending[o.client_order_id] = _Pending(o, o.qty)
        self._approved_ids.add(o.client_order_id)
        self._recent.append((now, o.symbol, o.side, o.qty, o.limit_price))
        self.note_order(o.strategy_id, now)
