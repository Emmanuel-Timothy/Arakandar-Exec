"""Off-trading-path event log: emit() never blocks or raises; a background task writes JSONL."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import asdict, is_dataclass
from decimal import Decimal
from enum import Enum
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)


def _default(o: Any) -> Any:
    if isinstance(o, Decimal):
        return str(o)
    if isinstance(o, Enum):
        return o.value
    if is_dataclass(o) and not isinstance(o, type):
        return asdict(o)
    return repr(o)


class LogSink:
    def __init__(self, path: str | Path, maxsize: int = 10_000) -> None:
        self._path = Path(path)
        self._q: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(maxsize)
        self.dropped = 0
        self._task: asyncio.Task[None] | None = None

    def emit(self, event: str, **data: Any) -> None:
        """Called on the trading path: O(1), never awaits, never raises."""
        try:
            self._q.put_nowait({"ts": time.time(), "event": event, **data})
        except asyncio.QueueFull:
            self.dropped += 1
        except Exception:  # noqa: BLE001 - logging must never break trading
            self.dropped += 1

    def start(self) -> None:
        if self._task is None:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._task = asyncio.create_task(self._run(), name="fluyt-logsink")

    async def close(self) -> None:
        if self._task is None:
            return
        await self._q.put(None)
        await self._task
        self._task = None

    async def _run(self) -> None:
        while True:
            batch = [await self._q.get()]
            while not self._q.empty() and len(batch) < 500:
                batch.append(self._q.get_nowait())
            stop = None in batch
            lines = [json.dumps(e, default=_default) for e in batch if e is not None]
            if lines:
                try:
                    await asyncio.to_thread(self._write, lines)
                except Exception:  # noqa: BLE001
                    log.exception("log sink write failed; %d events lost", len(lines))
            if stop:
                return

    def _write(self, lines: list[str]) -> None:
        with self._path.open("a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
