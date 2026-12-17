"""The monitor: turns executor events, feed events and polled state into alerts.

Runs as its own background tasks. Producers (executor tap, feed manager) only do a
put_nowait into a bounded queue. Polling only READS risk-gate / kill-switch / price state;
the monitor never trips, resets, flattens or places anything.

Alerts:
  kill switch tripped .......................... CRITICAL (event + poll)
  unknown broker state after timeout ........... CRITICAL (order_unknown)
  daily loss limit hit ......................... CRITICAL (poll)
  flatten order failed / flatten_orders raised . CRITICAL (not retried by the executor)
  cancel_all failed, fill mismatch ............. CRITICAL
  held position with stale / missing price ..... CRITICAL (loss limit is blind there)
  feed silent / FX unavailable / watchdog ...... CRITICAL
  feed disconnected, symbol stale, errors ...... WARNING
"""
from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Mapping
from decimal import Decimal
from typing import Any, Protocol

from fluyt.execution.protocols import KillSwitch, PriceSource
from fluyt.models import Order, Position
from fluyt.monitoring.alerts import Alert, AlertManager, Severity
from fluyt.monitoring.config import MonitoringConfig

# == fluyt.risk.gate.FLATTEN_STRATEGY (not imported: fluyt.config -> monitoring -> risk cycle;
# a test pins the two together).
FLATTEN_STRATEGY = "risk_flatten"
C, W, I = Severity.CRITICAL, Severity.WARNING, Severity.INFO


class GateView(Protocol):
    """Read-only view of fluyt.risk.RiskGate."""

    positions: dict[str, Position]

    @property
    def daily_loss_hit(self) -> bool: ...

    def daily_pnl(self) -> Decimal: ...


def _get(obj: Any, name: str) -> Any:
    return obj.get(name) if isinstance(obj, Mapping) else getattr(obj, name, None)


class Monitor:
    def __init__(self, cfg: MonitoringConfig, alerts: AlertManager, *, kill_switch: KillSwitch,
                 gate: GateView, prices: PriceSource,
                 feed_health: Callable[[], Mapping[str, Any]] | None = None,
                 max_daily_loss: Decimal | None = None, flatten_on_daily_loss: bool = False,
                 market_open: Callable[[str, float], bool] | None = None,
                 clock: Callable[[], float] = time.time) -> None:
        self._cfg, self.alerts, self._kill, self._gate = cfg, alerts, kill_switch, gate
        self._prices, self._feed_health, self._clock = prices, feed_health, clock
        self._max_loss, self._flatten_on_loss = max_daily_loss, flatten_on_daily_loss
        self._market_open = market_open  # symbol, ts -> session open (None: always open)
        self._q: asyncio.Queue[tuple[str, Any, Any]] = asyncio.Queue(cfg.event_queue_maxsize)
        self.dropped_events = 0
        self._reported_drops = 0
        self._tasks: list[asyncio.Task[None]] = []
        self._started_at: float | None = None  # feed watchdog grace: no message yet != dead yet

    # ---- producers: sync, O(1), never raise -----------------------------------------------
    def on_executor_event(self, event: str, data: dict[str, Any]) -> None:
        self._put(("exec", event, data))

    def on_feed_event(self, ev: Any) -> None:
        """FeedManager on_event callback (FeedEvent: ts, feed, kind, symbol, detail)."""
        self._put(("feed", None, ev))

    def _put(self, item: tuple[str, Any, Any]) -> None:
        try:
            self._q.put_nowait(item)
        except Exception:  # noqa: BLE001 - QueueFull or anything else: count, never raise
            self.dropped_events += 1

    # ---- lifecycle ---------------------------------------------------------------------------
    def start(self) -> None:
        if self._started_at is None:
            self._started_at = self._clock()
        self.alerts.start()
        if not self._tasks:
            self._tasks = [asyncio.create_task(self._consume(), name="fluyt-monitor-events"),
                           asyncio.create_task(self._poll(), name="fluyt-monitor-poll")]

    async def close(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        self.drain()
        await self.alerts.close()

    def drain(self) -> None:
        """Handle every queued event now (used on close and in tests)."""
        while not self._q.empty():
            self._handle(self._q.get_nowait())

    async def _consume(self) -> None:
        while True:
            self._handle(await self._q.get())

    async def _poll(self) -> None:
        while True:
            self.check_all()
            await asyncio.sleep(self._cfg.poll_s)

    def _handle(self, item: tuple[str, Any, Any]) -> None:
        src, event, data = item
        try:
            if src == "exec":
                self._exec_event(event, data)
            else:
                self._feed_event(data)
        except Exception as e:  # noqa: BLE001
            self.alerts.notify(Alert("monitor_error:event", W, "Monitor failed to handle an event",
                                     f"{src}/{event}: {e!r}"), cooldown_s=300)

    # ---- executor events ---------------------------------------------------------------------
    def _exec_event(self, event: str, d: dict[str, Any]) -> None:
        o: Order | None = d.get("order")
        cid = o.client_order_id if o is not None else "?"
        n = self.alerts.notify
        if o is not None and o.strategy_id == FLATTEN_STRATEGY and event in (
                "order_rejected", "order_failed", "order_unknown"):
            n(Alert(f"flatten_failed:{cid}", C, f"Flatten FAILED for {o.symbol}: position still open",
                    f"{d.get('reason', '')}. The executor does NOT retry flattens: close it manually.",
                    data={"order": cid, "side": o.side.value, "qty": str(o.qty)}))
            if event != "order_unknown":
                return
        if event == "kill_switch":
            self._kill_alert(str(d.get("reason", "")))
        elif event == "order_unknown":
            n(Alert(f"order_unknown:{cid}", C, "Unknown broker state after timeout",
                    f"{d.get('reason', '')}. Kill switch tripped. Check the order at the broker "
                    "and sync positions before resetting.",
                    data={"order": cid, "symbol": o.symbol if o else "?"}))
        elif event == "submit_uncertain":
            n(Alert(f"submit_uncertain:{cid}", W, "Order submit timed out; reconciling with broker",
                    str(d.get("error", "")), data={"order": cid}))
        elif event == "cancel_all_failed":
            n(Alert("cancel_all_failed", C, "cancel_all FAILED after kill switch",
                    f"{d.get('error', '')}. Orders may still be working at the broker."))
        elif event == "flatten_error":
            n(Alert("flatten_error", C, "Risk gate could not build flatten orders",
                    f"{d.get('error', '')}. Nothing was flattened; kill switch tripped."))
        elif event == "fill_mismatch":
            n(Alert(f"fill_mismatch:{cid}", C, "Fill does not match order; kill switch tripped",
                    f"fill={d.get('fill')!r}", data={"order": cid}))
        elif event == "order_failed" and str(d.get("status", "")) == "FAILED":
            n(Alert("broker_unavailable", W, "Broker unavailable; order not placed",
                    str(d.get("reason", "")), data={"order": cid}), cooldown_s=300)
        elif event == "flatten_requested":
            n(Alert("flatten_requested", W, f"Flatten requested: {d.get('n', 0)} order(s)",
                    str(d.get("reason", ""))), cooldown_s=60)
        elif event == "executor_stopped":
            n(Alert("executor_stopped", W, "Executor stopped", "No orders are being processed."))
        elif event == "strategy_stopped":
            n(Alert(f"strategy_stopped:{d.get('name')}", C, f"Strategy {d.get('name')} STOPPED",
                    f"{d.get('reason', '')}. It places no more orders; its position is NOT closed."))
        elif event == "strategy_warmup_failed":
            n(Alert(f"strategy_warmup:{d.get('name')}", W, f"Strategy {d.get('name')} warm-up failed",
                    f"{d.get('error', '')}. It warms up on live bars instead (trades later)."))
        elif event == "strategy_started":
            n(Alert(f"strategy_started:{d.get('name')}", I, f"Strategy {d.get('name')} started",
                    f"id={d.get('strategy_id')} run={d.get('run_id')} interval={d.get('interval')}"))
        elif event == "journal_error":
            n(Alert("journal_error", C, "Order journal write FAILED; kill switch tripped",
                    f"{d.get('error', '')}. Orders are not sent without a durable record. "
                    "Check disk space / permissions on executor.journal_path."))
        elif event == "order_late_resolved":
            f = d.get("fill")
            what = f"filled {f.qty} @ {f.price}" if f is not None else "not filled"
            n(Alert(f"late_resolved:{cid}", W, f"Unresolved order now known: {what}",
                    f"{d.get('reason', '')}. Risk gate updated. If the kill switch tripped over this "
                    "order, it stays tripped until you reset it.", data={"order": cid, "symbol": o.symbol if o else "?"}))
        elif event == "reconcile_failed":
            n(Alert(f"reconcile_failed:{cid}", W, "Still cannot confirm an order with the broker",
                    str(d.get("error", "")), data={"order": cid}), cooldown_s=600)
        elif event == "position_mismatch":
            n(Alert("position_mismatch", C, "Positions do NOT match broker balances",
                    f"{d.get('mismatches')}. Kill switch tripped. Check the account before resetting."))
        elif event == "liquidation_risk":
            n(Alert(f"liquidation_risk:{d.get('symbol')}", C,
                    f"{d.get('symbol')} is {d.get('distance_pct')}% from liquidation",
                    f"Mark {d.get('mark')}, liquidation price {d.get('liquidation')} (limit "
                    f"{d.get('min_pct')}%). New entries there are blocked; exits still pass. "
                    "Consider reducing: python -m fluyt reduce-only, or close it at the exchange.",
                    data={"symbol": d.get("symbol")}), cooldown_s=600)
        elif event == "reconciler_error":
            n(Alert("reconciler_error", W, "Order/position reconciler error",
                    str(d.get("error", ""))), cooldown_s=600)
        elif event == "heartbeat_failed":
            n(Alert("heartbeat_failed", W, "External heartbeat ping failing",
                    f"{d.get('error', '')}. The dead-man service may alert soon."), cooldown_s=1800)
        elif event == "day_rollover":
            n(Alert(f"day_rollover:{d.get('day')}", I, f"New trading day {d.get('day')}",
                    "Daily loss limit reset."))
        elif event == "executor_started":
            live = bool(d.get("live"))
            n(Alert("executor_started", W if live else I,
                    f"Executor started in {'LIVE' if live else 'PAPER'} mode"))

    # ---- feed events ---------------------------------------------------------------------------
    def _feed_event(self, ev: Any) -> None:
        feed, kind = str(_get(ev, "feed")), str(_get(ev, "kind"))
        sym, detail = _get(ev, "symbol"), str(_get(ev, "detail") or "")
        a, sc = self.alerts, self.alerts.set_condition
        base = f"feed:{feed}"
        if kind in ("disconnected", "reconnecting"):
            sc(f"{base}:conn", True, Alert("", W, f"Feed {feed} {kind}", detail))
        elif kind == "connected":
            sc(f"{base}:conn", False, Alert("", I, ""), "reconnected")
            sc(f"{base}:silent", False, Alert("", I, ""), "reconnected")
        elif kind == "feed_silent":  # the feed then reconnects; its `connected` clears this
            sc(f"{base}:silent", True, Alert("", C, f"Feed {feed} is silent (dead)", detail))
        elif kind == "symbol_recovered":
            sc(f"{base}:{sym}:stale", False, Alert("", I, ""), "fresh ticks again")
        elif kind == "symbol_stale":
            sc(f"{base}:{sym}:stale", True, Alert("", W, f"Stale data: {sym} on {feed}", detail))
        elif kind == "market_closed":
            sc(f"{base}:{sym}:stale", False, Alert("", I, ""), "market closed")
            a.notify(Alert(f"{base}:{sym}:closed", I, f"Market closed: {sym}",
                           f"{detail}. No trading until it reopens (orders rejected as stale)."))
        elif kind == "market_open":
            a.notify(Alert(f"{base}:{sym}:open", I, f"Market open: {sym}", detail))
        elif kind == "fx_unavailable":
            sc(f"{base}:fx", True, Alert("", C, f"FX conversion unavailable on {feed}",
                                         f"{detail}. Prices cannot be valued in base currency."))
        elif kind == "fx_recovered":
            sc(f"{base}:fx", False, Alert("", I, ""), "FX rates available again")
        elif kind == "error":
            a.notify(Alert(f"{base}:error", W, f"Feed {feed} error", detail), cooldown_s=60)

    # ---- polled state ----------------------------------------------------------------------------
    def check_all(self) -> None:
        for name, fn in (("kill_switch", self._check_kill), ("daily_loss", self._check_loss),
                         ("entry_guards", self._check_guards),
                         ("position_prices", self._check_position_prices),
                         ("feed_watchdog", self._check_feeds), ("self", self._check_self)):
            try:
                fn()
            except Exception as e:  # noqa: BLE001 - one broken check must not stop the others
                self.alerts.notify(Alert(f"monitor_error:{name}", W, f"Monitor check '{name}' failed",
                                         repr(e)), cooldown_s=300)
        self.alerts.tick()

    def _kill_alert(self, reason: str) -> None:
        self.alerts.set_condition("kill_switch", True, Alert(
            "", C, "KILL SWITCH TRIPPED: all trading halted",
            f"Reason: {reason or 'unknown'}. Manual reset required."))

    def _check_kill(self) -> None:
        if self._kill.is_tripped:
            self._kill_alert(self._kill.reason or "")
        else:
            self.alerts.set_condition("kill_switch", False, Alert("", I, ""), "kill switch reset")

    def _check_loss(self) -> None:
        hit = bool(self._gate.daily_loss_hit)

        def mk() -> Alert:
            limit = f" (limit -{self._max_loss})" if self._max_loss is not None else ""
            then = ("Flattening positions." if self._flatten_on_loss
                    else "Positions left open (flatten_on_daily_loss is off).")
            return Alert("", C, "DAILY LOSS LIMIT HIT: new orders stopped",
                         f"Day PnL {self._gate.daily_pnl()}{limit}. Only reducing orders allowed. {then}")
        self.alerts.set_condition("daily_loss", hit, mk, "new trading day")

    def _check_guards(self) -> None:
        """Reduce-only and loss-streak pause (gates without these attributes are skipped)."""
        ro = _get(self._gate, "reduce_only_reason")
        self.alerts.set_condition("reduce_only", ro is not None, Alert(
            "", W, "REDUCE-ONLY: new entries blocked",
            f"{ro}. Exits still allowed. Lift: python -m fluyt reduce-only --off"), "reduce-only lifted")
        pause = getattr(self._gate, "pause_reason", None)
        pr = pause(self._clock()) if callable(pause) else None
        self.alerts.set_condition("loss_streak", pr is not None, Alert(
            "", W, "LOSING STREAK: new entries paused", f"{pr}. Exits still allowed."),
            "loss-streak pause over")
        self._check_news()
        self._check_leverage()

    def _check_leverage(self) -> None:
        """risk.leverage: effective leverage above the cap (after losses), broker margin level near
        stop-out, broker equity snapshot missing when required."""
        fn = getattr(self._gate, "leverage_status", None)
        st = fn(self._clock()) if callable(fn) else None
        if not st:
            return
        lev, mx = st["leverage"], st["max"]
        self.alerts.set_condition("leverage_high", lev is not None and lev > mx, lambda: Alert(
            "", W, "EFFECTIVE LEVERAGE ABOVE CAP: new entries blocked",
            f"{lev:.2f}x > {mx}x (equity {st['equity']:.2f}). Exits still allowed; nothing is closed "
            "automatically."), "leverage back under the cap")
        ml, alert = st["margin_level_pct"], st["margin_alert_level_pct"]
        low = st["account_fresh"] and ml is not None and ml < alert
        so = st["stop_out_level_pct"]
        self.alerts.set_condition("margin_level_low", low, lambda: Alert(
            "", C, "BROKER MARGIN LEVEL LOW: close to stop-out",
            f"Margin level {ml:.0f}% (alert below {alert}%"
            + (f", broker stops out at {so}%" if so is not None else "")
            + "). New entries blocked. Check the account; reduce positions."), "margin level recovered")
        stale = bool(st["require_broker_equity"]) and not st["account_fresh"]
        age = st["account_age_s"]
        self.alerts.set_condition("account_stale", stale, lambda: Alert(
            "", W, "NO FRESH BROKER EQUITY: new entries blocked",
            f"Last account snapshot: {'never' if age is None else f'{age:.0f}s ago'}. "
            "Exits still allowed."), "broker equity available again")

    def _check_news(self) -> None:
        """News calendar (gate.blackout): stale -> WARNING; blackout windows -> INFO (log only by
        default, so Telegram is not pinged for every scheduled release)."""
        cal = getattr(self._gate, "blackout", None)
        if cal is None or not callable(getattr(cal, "active", None)):
            return
        now = self._clock()
        st = cal.stale_reason(now)
        blocks = cal.cfg.on_stale == "block_entries"
        self.alerts.set_condition("news_stale", st is not None, Alert(
            "", W, "NEWS CALENDAR STALE" + (": new entries blocked" if blocks else ""),
            f"{st}. " + ("Exits still allowed. " if blocks else "Entries NOT blocked around events. ")
            + "Check internet access to the calendar source."), "news calendar refreshed")
        act = cal.active(now)
        self.alerts.set_condition("news_blackout", bool(act), Alert(
            "", I, "News blackout: new entries paused in affected symbols",
            "; ".join(e.label() for e in act[:5])), "news blackout over")

    def _check_position_prices(self) -> None:
        now, cfg = self._clock(), self._cfg
        held: set[str] = set()
        for sym, p in list(self._gate.positions.items()):
            if not p.qty:
                continue
            held.add(sym)
            if self._market_open is not None and not self._market_open(sym, now):
                # Nothing trades, so nothing can move the price until the reopen (gap risk).
                self.alerts.set_condition(f"price:{sym}", False, Alert("", I, ""), "market closed")
                self.alerts.notify(Alert(f"closed_held:{sym}", I, f"Holding {sym} while its market is closed",
                                         f"Position {p.qty}. Price may gap at the reopen."),
                                   cooldown_s=12 * 3600)
                continue
            limit = cfg.position_price_stale_s_by_class.get(p.asset_class, cfg.position_price_stale_s)
            q = self._prices.latest(sym)
            age = None if q is None else now - q.ts
            stale = age is None or age > limit
            msg = "no price at all" if age is None else f"last price {age:.0f}s old (limit {limit:.0f}s)"
            self.alerts.set_condition(f"price:{sym}", stale, Alert(
                "", C, f"Stale price on HELD position {sym}",
                f"{msg}. Position {p.qty}; daily loss limit cannot see moves in it."),
                "fresh price")
        for key in self.alerts.active_keys("price:"):
            if key[len("price:"):] not in held:
                self.alerts.set_condition(key, False, Alert("", I, ""), "position closed")

    def _check_feeds(self) -> None:
        if self._feed_health is None:
            return
        now, cfg = self._clock(), self._cfg
        for name, h in self._feed_health().items():
            limit = cfg.feed_stale_s_by_feed.get(name, cfg.feed_stale_s)
            last = _get(h, "last_msg_ts")
            age = None if last is None else now - float(last)
            if age is None:  # never had a message: dead once the limit has passed since start
                up = None if self._started_at is None else now - self._started_at
                dead = up is None or up > limit
                msg = "no message received yet"
            else:
                dead = age > limit
                msg = f"last message {age:.0f}s ago"
            self.alerts.set_condition(f"feed_watchdog:{name}", dead, Alert(
                "", C, f"Feed {name} has gone quiet",
                f"{msg} (limit {limit:.0f}s), connected={_get(h, 'connected')}"), "messages flowing")

    def _check_self(self) -> None:
        lost = self.dropped_events + self.alerts.dropped
        if lost > self._reported_drops:
            self.alerts.notify(Alert("monitor_drops", W, "Monitoring is dropping events",
                                     f"{lost - self._reported_drops} new drops; queues are full."),
                               cooldown_s=300)
            self._reported_drops = lost
