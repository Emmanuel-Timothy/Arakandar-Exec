"""The single order executor.

ORDER PATH: every order goes submit() -> one queue -> one consumer task -> checks -> risk gate
-> journal intent (fsync) -> broker. Nothing else holds the broker. Orders are processed strictly
one at a time.

With a journal (fluyt.execution.journal): an approved order is written to disk BEFORE it is sent
and its outcome after, so a restart never reuses a client_order_id and knows which orders were
in flight. If the journal cannot be written the order is not sent and the kill switch trips.
"""
from __future__ import annotations

import asyncio
import itertools
import time
from collections import OrderedDict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from fluyt.execution.broker import (
    Broker, BrokerError, BrokerOrderNotFound, TransientBrokerError, call_with_retry,
)
from fluyt.execution.config import ExecutorConfig
from fluyt.execution.journal import OrderJournal
from fluyt.execution.logsink import LogSink
from fluyt.execution.protocols import KillSwitch, PriceSource, RiskGate
from fluyt.models import Fill, Order

if TYPE_CHECKING:
    from fluyt.config import AppConfig

_SEEN_IDS_MAX = 200_000
_PRIO_FLATTEN, _PRIO_NORMAL, _PRIO_STOP = 0, 1, 2


class ExecStatus(StrEnum):
    FILLED = "FILLED"      # fill may be partial (IOC); see report.fill.qty
    REJECTED = "REJECTED"  # rejected before reaching the broker, or by the broker
    FAILED = "FAILED"      # broker unreachable after retries; order confirmed not placed
    UNKNOWN = "UNKNOWN"    # broker state could not be confirmed; kill switch tripped


@dataclass(frozen=True, slots=True)
class ExecutionReport:
    order: Order
    status: ExecStatus
    reason: str = ""
    fill: Fill | None = None


@dataclass(slots=True)
class _Item:
    order: Order
    future: asyncio.Future[ExecutionReport]
    flatten: bool


class OrderExecutor:
    def __init__(self, cfg: ExecutorConfig, risk_gate: RiskGate, broker: Broker,
                 prices: PriceSource, kill_switch: KillSwitch, sink: LogSink, *,
                 live: bool = False, flatten_on_daily_loss: bool = False,
                 journal: OrderJournal | None = None, seen_ids: Iterable[str] = (),
                 clock: Callable[[], float] = time.time) -> None:
        if broker.is_live and not live:
            raise RuntimeError("live broker given but config is not live (mode: live + live_confirmed)")
        self._live, self._flatten_on_halt = live, flatten_on_daily_loss
        self._cfg, self._gate, self._broker = cfg, risk_gate, broker
        self._prices, self._kill, self._sink, self._clock = prices, kill_switch, sink, clock
        self._q: asyncio.PriorityQueue[tuple[int, int, _Item | None]] = asyncio.PriorityQueue()
        self._seq = itertools.count()
        self._pending_normal = 0
        self._seen: OrderedDict[str, None] = OrderedDict()
        for cid in seen_ids:  # every id ever sent (from the journal): never reused after restart
            self._remember(cid)
        self._journal = journal
        self.current_cid: str | None = None  # order being processed now (None when idle)
        self.processed = 0      # orders taken off the queue (reconciler consistency check)
        self._running = False
        self._stopping = False
        self._halt_flattened = False

    @classmethod
    def from_config(cls, app: AppConfig, risk_gate: RiskGate, broker: Broker, prices: PriceSource,
                    kill_switch: KillSwitch, sink: LogSink, *, journal: OrderJournal | None = None,
                    seen_ids: Iterable[str] = ()) -> OrderExecutor:
        return cls(app.executor, risk_gate, broker, prices, kill_switch, sink, live=app.is_live,
                   flatten_on_daily_loss=app.risk.flatten_on_daily_loss, journal=journal,
                   seen_ids=seen_ids)

    # ---- public API -------------------------------------------------------------------
    def submit(self, order: Order) -> asyncio.Future[ExecutionReport]:
        """The ONLY way to place an order. Non-blocking; resolves when the order is done."""
        fut: asyncio.Future[ExecutionReport] = asyncio.get_running_loop().create_future()
        if self._stopping:
            return self._done(fut, order, ExecStatus.REJECTED, "executor stopping")
        if self._kill.is_tripped:
            return self._done(fut, order, ExecStatus.REJECTED, f"kill switch: {self._kill.reason}")
        if self._pending_normal >= self._cfg.queue_maxsize:
            return self._done(fut, order, ExecStatus.REJECTED, "order queue full")
        self._pending_normal += 1
        self._q.put_nowait((_PRIO_NORMAL, next(self._seq), _Item(order, fut, flatten=False)))
        self._sink.emit("order_queued", order=order)
        return fut

    def request_flatten(self, reason: str) -> list[asyncio.Future[ExecutionReport]]:
        """Queue risk-gate flatten orders ahead of normal orders. Still risk-checked."""
        try:
            orders = self._gate.flatten_orders(self._clock())
        except Exception as e:  # noqa: BLE001
            self._kill.trip(f"risk gate flatten_orders raised: {e!r}")
            self._sink.emit("flatten_error", error=repr(e))
            return []
        self._sink.emit("flatten_requested", reason=reason, n=len(orders))
        loop = asyncio.get_running_loop()
        futs = []
        for o in orders:
            fut: asyncio.Future[ExecutionReport] = loop.create_future()
            self._q.put_nowait((_PRIO_FLATTEN, next(self._seq), _Item(o, fut, flatten=True)))
            futs.append(fut)
        return futs

    async def stop(self) -> None:
        """Stop accepting orders; queued orders are rejected; run() returns."""
        self._stopping = True
        self._q.put_nowait((_PRIO_STOP, next(self._seq), None))

    async def run(self) -> None:
        """Single consumer. Raises if a second consumer is started."""
        if self._running:
            raise RuntimeError("executor already running: exactly one consumer allowed")
        self._running = True
        watcher = asyncio.create_task(self._watch_kill(), name="fluyt-watch")
        self._sink.emit("executor_started", live=self._live, broker_live=self._broker.is_live)
        try:
            while True:
                _, _, item = await self._q.get()
                if item is None:
                    break
                if not item.flatten:
                    self._pending_normal -= 1
                if self._stopping:
                    self._finish(item, ExecutionReport(item.order, ExecStatus.REJECTED,
                                                       "executor stopping"))
                    continue
                self.processed += 1
                self.current_cid = item.order.client_order_id
                try:
                    report = await self._process(item)
                except Exception as e:  # noqa: BLE001 - a bug here must halt, never loop on
                    self._kill.trip(f"executor internal error: {e!r}")
                    report = ExecutionReport(item.order, ExecStatus.UNKNOWN, f"internal error: {e!r}")
                finally:
                    self.current_cid = None
                self._finish(item, report)
                self._after_order()
            while not self._q.empty():  # drain anything queued after stop
                _, _, item = self._q.get_nowait()
                if item is not None:
                    self._finish(item, ExecutionReport(item.order, ExecStatus.REJECTED,
                                                       "executor stopped"))
        finally:
            watcher.cancel()
            self._running = False
            self._sink.emit("executor_stopped")

    # ---- order processing -------------------------------------------------------------
    async def _process(self, item: _Item) -> ExecutionReport:
        o, cfg = item.order, self._cfg
        # Flatten orders pass here only; the risk gate decides (kill_switch_allows_reducing).
        if self._kill.is_tripped and not item.flatten:
            return self._reject(o, f"kill switch: {self._kill.reason}")
        if o.client_order_id in self._seen:  # it is the broker idempotency key: never reuse
            return self._reject(o, "duplicate client_order_id")
        self._remember(o.client_order_id)
        now = self._clock()
        quote = self._prices.latest(o.symbol)
        if quote is None or not quote.price.is_finite() or quote.price <= 0:
            return self._reject(o, "no market price")
        if now - quote.ts > cfg.max_quote_age_s:
            return self._reject(o, f"stale market price: {now - quote.ts:.3f}s old")
        if quote.ts > now + cfg.max_quote_age_s:
            return self._reject(o, "market price timestamp in the future")
        # Signal tick age / skew, duplicates, conflicts and limits: risk gate.
        try:
            decision = self._gate.check(o, quote.price, now)
        except Exception as e:  # noqa: BLE001
            self._kill.trip(f"risk gate raised: {e!r}")
            return self._reject(o, f"risk gate error: {e!r}")
        if not decision.approved:
            return self._reject(o, f"risk: {decision.reason}")
        # From here the gate holds a reservation: every exit must call on_fill,
        # on_reject_or_cancel, or (state unknown) trip the kill switch.
        if self._journal is not None and not await self._jw(self._journal.intent, o, now):
            return self._release(o, ExecStatus.REJECTED, "order journal write failed; not sent")
        self._sink.emit("order_submit", order=o, flatten=item.flatten)
        report = await self._submit(o)
        if self._journal is not None:
            await self._journal_outcome(report)
        return report

    async def _journal_outcome(self, r: ExecutionReport) -> None:
        """UNKNOWN stays open in the journal: the reconciler / next startup resolves it."""
        assert self._journal is not None
        cid = r.order.client_order_id
        if r.status is ExecStatus.UNKNOWN:
            return
        if r.fill is not None and not await self._jw(self._journal.fill, r.fill, True):
            return
        await self._jw(self._journal.done, cid, r.status.value, r.reason)

    async def _jw(self, fn: Callable[..., None], *args: object) -> bool:
        """Blocking journal write in a worker thread. Failure trips the kill switch: without a
        durable record a restart could reuse an id or lose a position."""
        try:
            await asyncio.to_thread(fn, *args)
            return True
        except Exception as e:  # noqa: BLE001
            self._kill.trip(f"order journal write failed: {e!r}")
            self._sink.emit("journal_error", error=repr(e))
            return False

    # ---- late resolution / day rollover (called from the runtime, between orders) ------------
    async def resolve_late(self, order: Order, fill: Fill | None, reason: str) -> None:
        """An order left UNKNOWN (or in flight at a crash) now has a final broker answer. Applies
        it to the risk gate exactly like a normal outcome and closes it in the journal. Never
        resets the kill switch: a person decides when trading resumes."""
        cid = order.client_order_id
        try:
            if fill is not None:
                self._gate.on_fill(fill)
            else:
                self._gate.on_reject_or_cancel(order)
        except Exception as e:  # noqa: BLE001
            self._kill.trip(f"risk gate raised on late resolution of {cid}: {e!r}")
        self._sink.emit("order_late_resolved", order=order, fill=fill, reason=reason)
        if self._journal is not None:
            if fill is not None and not await self._jw(self._journal.fill, fill, True):
                return
            await self._jw(self._journal.done, cid,
                           (ExecStatus.FILLED if fill is not None else ExecStatus.FAILED).value, reason)

    async def roll_day(self, day: str) -> None:
        """Trading-day rollover: resets the daily loss baseline (never the kill switch)."""
        now = self._clock()
        sod = self._gate.reset_day(now, day)
        self._sink.emit("day_rollover", day=day, sod_unrealized=sod)
        if self._journal is not None:
            await self._jw(self._journal.day, day, now, sod)

    async def _submit(self, o: Order) -> ExecutionReport:
        cfg = self._cfg
        try:
            fill = await call_with_retry(
                lambda: self._broker.submit_order(o), timeout=cfg.broker_timeout_s,
                retries=cfg.broker_retries, backoff_base=cfg.backoff_base_s,
                backoff_max=cfg.backoff_max_s, retry_on_timeout=False)
        except TransientBrokerError as e:
            return self._release(o, ExecStatus.FAILED, f"broker unavailable: {e}")
        except BrokerOrderNotFound as e:
            return self._release(o, ExecStatus.REJECTED, f"broker: {e}")
        except BrokerError as e:
            return self._release(o, ExecStatus.REJECTED, f"broker rejected: {e}")
        except asyncio.CancelledError:
            self._kill.trip("executor cancelled mid-submit")
            raise
        except Exception as e:  # noqa: BLE001 - timeout or unexpected: order may be live
            self._sink.emit("submit_uncertain", order=o, error=repr(e))
            return await self._reconcile(o, repr(e))
        return self._apply_fill(o, fill)

    async def _reconcile(self, o: Order, why: str) -> ExecutionReport:
        """Submit outcome unknown. Never resubmit blindly: ask the broker what happened."""
        cfg = self._cfg
        try:
            fill = await call_with_retry(
                lambda: self._broker.get_order(o.client_order_id), timeout=cfg.broker_timeout_s,
                retries=cfg.broker_retries, backoff_base=cfg.backoff_base_s,
                backoff_max=cfg.backoff_max_s, retry_on_timeout=True)
        except BrokerOrderNotFound:
            return self._release(o, ExecStatus.FAILED, f"submit failed ({why}); broker has no record")
        except asyncio.CancelledError:
            self._kill.trip("executor cancelled mid-reconcile")
            raise
        except Exception as e:  # noqa: BLE001
            return self._unknown(o, f"submit {why}; reconcile failed: {e!r}")
        if fill is None:
            return self._unknown(o, f"submit {why}; order exists at broker but is not filled")
        return self._apply_fill(o, fill)

    def _apply_fill(self, o: Order, fill: Fill) -> ExecutionReport:
        bad = (fill.client_order_id != o.client_order_id or fill.symbol != o.symbol
               or fill.side is not o.side or not (0 < fill.qty <= o.qty) or fill.price <= 0)
        try:
            self._gate.on_fill(fill)  # the position is real either way: record it
        except Exception as e:  # noqa: BLE001
            self._kill.trip(f"risk gate on_fill raised: {e!r}")
        if bad:
            self._kill.trip(f"fill does not match order {o.client_order_id}")
            self._sink.emit("fill_mismatch", order=o, fill=fill)
        self._sink.emit("order_filled", order=o, fill=fill)
        return ExecutionReport(o, ExecStatus.FILLED, "partial" if fill.qty < o.qty else "", fill)

    # ---- helpers ----------------------------------------------------------------------
    def _after_order(self) -> None:
        """Flatten once per daily-loss halt episode, if configured."""
        if self._kill.is_tripped:
            return
        try:
            halted = self._gate.halted
        except Exception as e:  # noqa: BLE001
            self._kill.trip(f"risk gate halted raised: {e!r}")
            return
        if halted and self._flatten_on_halt and not self._halt_flattened:
            self._halt_flattened = True
            self.request_flatten("risk gate halted")
        elif not halted:
            self._halt_flattened = False

    async def _watch_kill(self) -> None:
        """Polled, not event-driven: the kill switch may be tripped by a sentinel file or another
        thread, and the daily loss limit by a price update. Orders never depend on this loop:
        _process checks the kill switch itself and the risk gate checks the loss limit."""
        killed = False
        while True:
            tripped = self._kill.is_tripped
            if tripped and not killed:
                await self._on_kill(self._kill.reason or "tripped")
            killed = tripped  # re-arms after a manual reset
            self._after_order()
            await asyncio.sleep(self._cfg.kill_poll_s)

    async def _on_kill(self, reason: str) -> None:
        self._sink.emit("kill_switch", reason=reason)
        try:
            await call_with_retry(
                self._broker.cancel_all, timeout=self._cfg.broker_timeout_s,
                retries=self._cfg.broker_retries, backoff_base=self._cfg.backoff_base_s,
                backoff_max=self._cfg.backoff_max_s, retry_on_timeout=True)
            self._sink.emit("cancel_all_ok")
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            self._sink.emit("cancel_all_failed", error=repr(e))
        if self._cfg.flatten_on_kill:
            self.request_flatten(f"kill switch: {reason}")

    def _remember(self, cid: str) -> None:
        self._seen[cid] = None
        if len(self._seen) > _SEEN_IDS_MAX:
            self._seen.popitem(last=False)

    def _reject(self, o: Order, reason: str) -> ExecutionReport:
        self._sink.emit("order_rejected", order=o, reason=reason)
        return ExecutionReport(o, ExecStatus.REJECTED, reason)

    def _release(self, o: Order, status: ExecStatus, reason: str) -> ExecutionReport:
        try:
            self._gate.on_reject_or_cancel(o)
        except Exception as e:  # noqa: BLE001
            self._kill.trip(f"risk gate on_reject_or_cancel raised: {e!r}")
        self._sink.emit("order_failed", order=o, status=status, reason=reason)
        return ExecutionReport(o, status, reason)

    def _unknown(self, o: Order, reason: str) -> ExecutionReport:
        self._kill.trip(f"unresolved order state {o.client_order_id}")
        self._sink.emit("order_unknown", order=o, reason=reason)
        return ExecutionReport(o, ExecStatus.UNKNOWN, reason)

    def _finish(self, item: _Item, report: ExecutionReport) -> None:
        if not item.future.done():
            item.future.set_result(report)

    def _done(self, fut: asyncio.Future[ExecutionReport], o: Order, status: ExecStatus,
              reason: str) -> asyncio.Future[ExecutionReport]:
        self._sink.emit("order_rejected", order=o, reason=reason)
        fut.set_result(ExecutionReport(o, status, reason))
        return fut
