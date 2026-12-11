"""Alert model and the alert manager.

notify()/set_condition() never block, never await, never raise. Each sink has its own
bounded queue and worker task, so a slow or dead sink (Telegram down) never delays another
(the log) and never touches the trading path. Every send has a timeout and retry/backoff.
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from enum import IntEnum
from typing import Protocol

from fluyt.monitoring.config import MonitoringConfig

log = logging.getLogger(__name__)


class Severity(IntEnum):
    INFO = 10
    WARNING = 20
    CRITICAL = 30

    @classmethod
    def parse(cls, name: str) -> Severity:
        return cls[name.upper()]


@dataclass(frozen=True, slots=True)
class Alert:
    key: str            # dedup key, e.g. "kill_switch", "feed:binance"
    severity: Severity
    title: str
    detail: str = ""
    ts: float = 0.0
    resolved: bool = False
    data: dict[str, str] = field(default_factory=dict)


class AlertSink(Protocol):
    name: str
    min_severity: Severity

    async def send(self, alert: Alert, prefix: str) -> None:
        """Deliver one alert. Raise TransientSinkError to have it retried."""
        ...


class SinkError(Exception):
    """Permanent failure (bad token, bad request). Not retried."""


class TransientSinkError(SinkError):
    """Temporary failure (network, 429, 5xx). Retried with backoff."""

    def __init__(self, msg: str, retry_after: float | None = None) -> None:
        super().__init__(msg)
        self.retry_after = retry_after


@dataclass(slots=True)
class _Cond:
    alert: Alert
    since: float
    last_sent: float


class AlertManager:
    def __init__(self, cfg: MonitoringConfig, sinks: list[AlertSink], *, prefix: str = "[Fluyt]",
                 clock: Callable[[], float] = time.time) -> None:
        self._cfg, self._sinks, self._prefix, self._clock = cfg, sinks, prefix, clock
        self._queues: dict[str, asyncio.Queue[Alert | None]] = {
            s.name: asyncio.Queue(cfg.sink_queue_maxsize) for s in sinks}
        self._tasks: list[asyncio.Task[None]] = []
        self._active: dict[str, _Cond] = {}
        self._cooldown: dict[str, float] = {}
        self.dropped = 0
        self.failed = 0
        self.sent = 0

    # ---- producer side: sync, O(1), never raises ----------------------------------------
    def notify(self, alert: Alert, *, cooldown_s: float = 0.0) -> None:
        """One-off alert. With cooldown_s, the same key is suppressed for that long."""
        try:
            now = self._clock()
            if cooldown_s > 0:
                last = self._cooldown.get(alert.key)
                if last is not None and now - last < cooldown_s:
                    return
                self._cooldown[alert.key] = now
            self._enqueue(replace(alert, ts=alert.ts or now))
        except Exception:  # noqa: BLE001 - alerting must never break the caller
            self.dropped += 1

    def set_condition(self, key: str, active: bool, alert: Callable[[], Alert] | Alert,
                      resolved_msg: str = "") -> None:
        """Level-triggered alert: fires once when it becomes active (tick() repeats it every
        renotify_s while active) and sends one INFO 'resolved' when it clears."""
        try:
            now = self._clock()
            cur = self._active.get(key)
            if active and cur is None:
                a = replace(alert() if callable(alert) else alert, key=key, ts=now)
                self._active[key] = _Cond(a, now, now)
                self._enqueue(a)
            elif not active and cur is not None:
                del self._active[key]
                # The resolution goes to exactly the sinks that received the alert.
                self._enqueue(Alert(key, Severity.INFO, f"RESOLVED: {cur.alert.title}",
                                    resolved_msg, now, resolved=True), level=cur.alert.severity)
        except Exception:  # noqa: BLE001
            self.dropped += 1

    def tick(self) -> None:
        """Repeat every unresolved condition whose renotify_s has elapsed."""
        now = self._clock()
        for c in self._active.values():
            if now - c.last_sent >= self._cfg.renotify_s:
                c.last_sent = now
                mins = int((now - c.since) // 60)
                self._enqueue(replace(c.alert, ts=now, title=f"{c.alert.title} (still active, {mins} min)"))

    def is_active(self, key: str) -> bool:
        return key in self._active

    def active_keys(self, prefix: str = "") -> list[str]:
        return [k for k in self._active if k.startswith(prefix)]

    def _enqueue(self, a: Alert, level: Severity | None = None) -> None:
        level = a.severity if level is None else level
        for s in self._sinks:
            if level >= s.min_severity:
                try:
                    self._queues[s.name].put_nowait(a)
                except asyncio.QueueFull:
                    self.dropped += 1

    # ---- lifecycle ------------------------------------------------------------------------
    def start(self) -> None:
        if not self._tasks:
            self._tasks = [asyncio.create_task(self._worker(s), name=f"fluyt-alert-{s.name}")
                           for s in self._sinks]

    async def close(self, timeout: float = 15.0) -> None:
        """Flush queued alerts (bounded by timeout), then stop the workers."""
        if not self._tasks:
            return
        for q in self._queues.values():
            try:
                q.put_nowait(None)
            except asyncio.QueueFull:
                pass
        _, pending = await asyncio.wait(self._tasks, timeout=timeout)
        for t in pending:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []

    async def _worker(self, sink: AlertSink) -> None:
        q, cfg = self._queues[sink.name], self._cfg
        while True:
            a = await q.get()
            if a is None:
                return
            attempt = 0
            while True:
                try:
                    await asyncio.wait_for(sink.send(a, self._prefix), cfg.sink_timeout_s)
                    self.sent += 1
                    break
                except asyncio.CancelledError:
                    raise
                except (TransientSinkError, TimeoutError) as e:
                    if attempt >= cfg.sink_retries:
                        self._fail(sink, a, e)
                        break
                    delay = min(cfg.backoff_max_s, cfg.backoff_base_s * (2 ** attempt))
                    delay *= 0.5 + random.random() / 2
                    ra = getattr(e, "retry_after", None)
                    if ra:
                        delay = max(delay, min(float(ra), cfg.backoff_max_s))
                    attempt += 1
                    await asyncio.sleep(delay)
                except Exception as e:  # noqa: BLE001 - permanent: drop, keep the worker alive
                    self._fail(sink, a, e)
                    break

    def _fail(self, sink: AlertSink, a: Alert, e: BaseException) -> None:
        self.failed += 1
        # Error text from sinks is already secret-free (TelegramSink redacts its token).
        log.error("alert sink %s failed to deliver %s: %s", sink.name, a.key, e)
