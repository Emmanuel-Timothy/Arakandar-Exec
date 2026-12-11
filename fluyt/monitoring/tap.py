"""Executor event tap.

ORDER PATH NOTE: the executor already calls sink.emit() on the trading path. AlertingLogSink
is a drop-in LogSink whose emit() also hands the event to the monitor with one put_nowait.
It never awaits, never raises, and never blocks: if the monitor queue is full the event is
dropped from monitoring (still written to the JSONL log) and counted.
"""
from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

from fluyt.execution.logsink import LogSink

EventHandler = Callable[[str, dict[str, Any]], None]


class AlertingLogSink(LogSink):
    def __init__(self, path: str | Path, on_event: EventHandler, maxsize: int = 10_000) -> None:
        super().__init__(path, maxsize)
        self._on_event = on_event
        self.tap_errors = 0

    def emit(self, event: str, **data: Any) -> None:
        super().emit(event, **data)
        try:
            self._on_event(event, data)
        except Exception:  # noqa: BLE001 - monitoring must never break trading
            self.tap_errors += 1
