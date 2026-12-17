"""Restart recovery and the background reconciler.

ORDER PATH (read-only toward the broker: get_order and balances only; never places or cancels).

restore_gate(gate, state)      rebuild positions / day PnL from the journal (startup, no I/O)
Reconciler.resolve_open()      orders sent with no final answer (in flight at a crash, or UNKNOWN
                               after a timeout): ask the broker, then apply the answer through
                               OrderExecutor.resolve_late (risk gate + journal). Catches late fills.
Reconciler.check_positions()   gate positions vs the broker. Spot brokers (BalanceSource): the
                               broker holding LESS than the gate believes trips the kill switch
                               (sells would fail or oversell). Margin/CFD brokers with signed net
                               positions (PositionSource, e.g. MT5): two-sided, any difference
                               beyond tolerance either way (longs AND shorts) trips it.
Reconciler.check_account()     margin/CFD brokers with get_account (AccountSource): equity and
                               margin level -> RiskGate.update_account, for the effective-leverage
                               cap (risk.leverage) and the monitor's margin alerts. Leveraged
                               brokers with get_liquidation_prices (LiquidationSource, Binance
                               USD-M): liquidation prices -> RiskGate.update_liquidation, and a
                               liquidation_risk alert for a position nearer than
                               risk.margin.min_liquidation_distance_pct. Never places orders.
Reconciler.run()               all of the above on a timer, off the order path.

Nothing here resets the kill switch. An order the broker still cannot answer for at startup trips
it (persisted), so the bot never trades on top of an unknown position.
"""
from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from collections.abc import Callable
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from fluyt.execution.broker import Broker, BrokerOrderNotFound, call_with_retry
from fluyt.execution.config import ExecutorConfig
from fluyt.execution.journal import (
    JournalState,
    OpenOrder,
    OrderJournal,
    fill_from_json,
    order_from_json,
)
from fluyt.execution.logsink import LogSink
from fluyt.execution.protocols import KillSwitch
from fluyt.models import AccountState

if TYPE_CHECKING:
    from fluyt.execution.executor import OrderExecutor
    from fluyt.risk.gate import RiskGate

ZERO = Decimal(0)


def restore_gate(gate: RiskGate, st: JournalState) -> None:
    """Replay the journal into a fresh gate through its normal hooks (same math as live)."""
    if st.gate is not None:
        gate.restore_state(st.gate)
    for rec in st.events:
        if rec["t"] == "fill":
            gate.on_fill(fill_from_json(rec["fill"]), bool(rec.get("order_done", True)))
        elif rec["t"] == "day":
            gate.reset_day(float(rec["ts"]), str(rec["day"]), Decimal(rec["sod_unrealized"]))
        elif rec["t"] == "intent":
            gate.note_order(order_from_json(rec["order"]).strategy_id, float(rec["ts"]))


class Reconciler:
    def __init__(self, cfg: ExecutorConfig, executor: OrderExecutor, broker: Broker,
                 gate: RiskGate, journal: OrderJournal, kill_switch: KillSwitch, sink: LogSink, *,
                 clock: Callable[[], float] = time.time) -> None:
        self._cfg, self._ex, self._broker, self._gate = cfg, executor, broker, gate
        self._journal, self._kill, self._sink, self._clock = journal, kill_switch, sink, clock
        self._last_pos_check = float("-inf")
        self._last_acct_check = float("-inf")

    # ---- unresolved orders ------------------------------------------------------------------
    async def resolve_open(self, *, startup: bool = False) -> int:
        """Resolve what can be resolved; returns how many orders are still open. At startup we
        wait out restart_settle_s, and anything still unresolved trips the kill switch."""
        left = 0
        for oo in self._journal.open_orders():
            if oo.order.client_order_id == self._ex.current_cid:
                continue  # the executor is handling it right now
            wait = oo.ts + self._cfg.restart_settle_s - self._clock()
            if wait > 0:
                if not startup:
                    left += 1
                    continue
                await asyncio.sleep(wait)
            if not await self._resolve(oo):
                left += 1
        if startup and left:
            self._kill.trip(f"{left} order(s) from before the restart could not be reconciled")
        return left

    async def _resolve(self, oo: OpenOrder) -> bool:
        o, c = oo.order, self._cfg
        try:
            fill = await call_with_retry(
                lambda: self._broker.get_order(o.client_order_id), timeout=c.broker_timeout_s,
                retries=c.broker_retries, backoff_base=c.backoff_base_s,
                backoff_max=c.backoff_max_s, retry_on_timeout=True)
        except BrokerOrderNotFound as e:  # incl. "closed with nothing filled"
            await self._ex.resolve_late(o, None, f"broker: not filled ({e})")
            return True
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 - try again next round
            self._sink.emit("reconcile_failed", order=o, error=repr(e))
            return False
        if fill is None:  # known but still working: IOC should never rest, keep asking
            self._sink.emit("reconcile_failed", order=o, error="order still working at broker")
            return False
        await self._ex.resolve_late(o, fill, "late fill found at broker")
        return True

    # ---- positions vs balances --------------------------------------------------------------
    async def check_positions(self) -> bool | None:
        """True ok, False mismatch (kill switch tripped), None skipped (no capability / busy)."""
        if getattr(self._broker, "get_positions", None) is not None:
            return await self._check_net_positions()
        get = getattr(self._broker, "get_balances", None)
        asset_of = getattr(self._broker, "balance_asset", None)
        if get is None or asset_of is None or self._ex.current_cid is not None:
            return None
        before = self._ex.processed
        c = self._cfg
        balances: dict[str, Decimal] = await call_with_retry(
            get, timeout=c.broker_timeout_s, retries=c.broker_retries,
            backoff_base=c.backoff_base_s, backoff_max=c.backoff_max_s, retry_on_timeout=True)
        if self._ex.current_cid is not None or self._ex.processed != before:
            return None  # an order ran meanwhile: the two views are not from the same moment
        want: dict[str, Decimal] = defaultdict(lambda: ZERO)
        marks: dict[str, Decimal] = {}  # no price: value the shortfall as unbounded (fail closed)
        for sym, p in self._gate.positions.items():
            asset = asset_of(sym)
            if asset is not None and p.qty:
                want[asset] += p.qty
                m = self._gate.mark_price(sym)
                marks[asset] = m if m is not None and m > 0 else Decimal("Infinity")
        tol = c.position_tolerance_pct / 100
        bad: list[dict[str, Any]] = []
        for asset, qty in want.items():
            held = balances.get(asset, ZERO)
            short = qty - held
            if qty < 0 or (short > qty * tol and short * marks[asset] > c.position_dust_notional):
                bad.append({"asset": asset, "gate_qty": str(qty), "broker_qty": str(held)})
        if bad:
            self._kill.trip(f"positions do not match broker balances: {bad}")
            self._sink.emit("position_mismatch", mismatches=bad)
            return False
        self._sink.emit("position_check_ok", assets=sorted(want))
        return True

    async def _check_net_positions(self) -> bool | None:
        """Signed broker net positions vs signed gate positions, per symbol, both directions. A
        difference counts when it exceeds position_tolerance_pct of the gate's |qty| AND is worth
        more than position_dust_notional (unpriced: always counts)."""
        if self._ex.current_cid is not None:
            return None
        before = self._ex.processed
        c = self._cfg
        held: dict[str, Decimal] = await call_with_retry(
            self._broker.get_positions, timeout=c.broker_timeout_s,  # type: ignore[attr-defined]
            retries=c.broker_retries, backoff_base=c.backoff_base_s, backoff_max=c.backoff_max_s,
            retry_on_timeout=True)
        if self._ex.current_cid is not None or self._ex.processed != before:
            return None
        mine = getattr(self._broker, "position_symbols", None)
        syms = set(mine()) if mine is not None else set(held)
        gate = self._gate.positions
        tol = c.position_tolerance_pct / 100
        bad: list[dict[str, Any]] = []
        for sym in sorted(syms | (set(held) & set(gate))):
            want = gate[sym].qty if sym in gate else ZERO
            have = held.get(sym, ZERO)
            diff = abs(have - want)
            if not diff or diff <= abs(want) * tol:
                continue
            m = self._gate.mark_price(sym)
            if m is not None and m > 0 and diff * m <= c.position_dust_notional:
                continue
            bad.append({"symbol": sym, "gate_qty": str(want), "broker_qty": str(have)})
        if bad:
            self._kill.trip(f"positions do not match broker positions: {bad}")
            self._sink.emit("position_mismatch", mismatches=bad)
            return False
        self._sink.emit("position_check_ok", assets=sorted(syms))
        return True

    # ---- account equity / margin -----------------------------------------------------------
    async def check_account(self) -> AccountState | None:
        """Read equity and margin level and hand them to the gate. None if the broker cannot."""
        get = getattr(self._broker, "get_account", None)
        if get is None:
            return None
        c = self._cfg
        acct: AccountState = await call_with_retry(
            get, timeout=c.broker_timeout_s, retries=c.broker_retries,
            backoff_base=c.backoff_base_s, backoff_max=c.backoff_max_s, retry_on_timeout=True)
        self._gate.update_account(acct)
        await self.check_liquidation()
        return acct

    async def check_liquidation(self) -> bool | None:
        """Exchange liquidation prices into the gate; True ok, False alert raised, None skipped."""
        get = getattr(self._broker, "get_liquidation_prices", None)
        mc = self._gate.cfg.margin
        if get is None or mc is None:
            return None
        c = self._cfg
        ts = self._clock()
        liq: dict[str, Decimal] = await call_with_retry(
            get, timeout=c.broker_timeout_s, retries=c.broker_retries, backoff_base=c.backoff_base_s,
            backoff_max=c.backoff_max_s, retry_on_timeout=True)
        self._gate.update_liquidation(liq, ts)
        ok = True
        for sym, px in sorted(liq.items()):
            dist = self._gate.liquidation_distance_pct(sym)
            if dist is not None and dist < mc.min_liquidation_distance_pct:
                ok = False
                self._sink.emit("liquidation_risk", symbol=sym, distance_pct=f"{dist:.1f}",
                                liquidation=str(px), mark=str(self._gate.mark_price(sym)),
                                min_pct=str(mc.min_liquidation_distance_pct))
        return ok

    # ---- background loop --------------------------------------------------------------------
    async def run(self) -> None:
        while True:
            await asyncio.sleep(self._cfg.reconcile_interval_s)
            await self.tick()

    async def tick(self) -> None:
        try:
            if self._journal.open_orders():
                await self.resolve_open()
            now = self._clock()
            if now - self._last_pos_check >= self._cfg.position_check_s:
                if await self.check_positions() is not None:
                    self._last_pos_check = now
            if now - self._last_acct_check >= self._cfg.account_check_s:
                self._last_acct_check = now  # a failure retries next period, not every tick
                await self.check_account()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 - never die; the monitor alerts on this
            self._sink.emit("reconciler_error", error=repr(e))
