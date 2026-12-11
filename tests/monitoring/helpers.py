from __future__ import annotations

import asyncio
from typing import Any

from fluyt.monitoring import Alert, AlertManager, MonitoringConfig, Severity

T0 = 1_800_000_000.0


class Clock:
    def __init__(self) -> None:
        self.t = T0

    def __call__(self) -> float:
        return self.t


class RecSink:
    """Records alerts; optional scripted failures per send."""

    def __init__(self, name: str = "rec", min_severity: Severity = Severity.INFO,
                 script: list[Any] | None = None) -> None:
        self.name, self.min_severity = name, min_severity
        self.script = script or []
        self.got: list[Alert] = []
        self.attempts = 0

    async def send(self, alert: Alert, prefix: str) -> None:
        self.attempts += 1
        if self.script:
            step = self.script.pop(0)
            if step == "hang":
                await asyncio.sleep(3600)
            elif isinstance(step, BaseException):
                raise step
        self.got.append(alert)

    def titles(self) -> list[str]:
        return [a.title for a in self.got]

    def keys(self) -> list[str]:
        return [a.key for a in self.got]


def fast_cfg(**kw: Any) -> MonitoringConfig:
    base: dict[str, Any] = dict(sink_timeout_s=0.05, sink_retries=2, backoff_base_s=0.001,
                                backoff_max_s=0.002, poll_s=0.005, renotify_s=60)
    base.update(kw)
    return MonitoringConfig(**base)


async def flush(mgr: AlertManager) -> None:
    """Let the sink workers deliver everything queued."""
    for _ in range(200):
        if all(q.empty() for q in mgr._queues.values()):
            break
        await asyncio.sleep(0.001)
    await asyncio.sleep(0.01)
