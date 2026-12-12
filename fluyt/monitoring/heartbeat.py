"""External heartbeat (dead-man's switch).

Telegram alerts come from inside the process, so they die with it. This pings an outside service
(e.g. healthchecks.io, Better Stack, Uptime Kuma push monitor) every interval while the process
is healthy; that service alerts when the pings STOP: crash, hang, blocked event loop, host down,
network gone. Unhealthy (executor task dead) pings `<url>/fail` so the alert is immediate.

The URL is a secret (anyone holding it can fake pings): env FLUYT_HEARTBEAT_URL only, never logged.
Off the trading path: own task, bounded timeout and retries, never raises.
"""
from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Callable

import httpx

log = logging.getLogger(__name__)
ENV_URL = "FLUYT_HEARTBEAT_URL"
Emit = Callable[..., None]


class Heartbeat:
    def __init__(self, url: str, *, interval_s: float, timeout_s: float, retries: int,
                 healthy: Callable[[], bool], emit: Emit | None = None,
                 transport: httpx.AsyncBaseTransport | None = None) -> None:
        if not url.startswith("https://"):
            raise ValueError(f"{ENV_URL} must be an https:// URL")
        self._url = url.rstrip("/")
        self._interval, self._retries, self._healthy = interval_s, retries, healthy
        self._emit: Emit = emit or (lambda *a, **k: None)
        self._http = httpx.AsyncClient(timeout=timeout_s, transport=transport)
        self.sent = 0
        self.failed = 0

    def __repr__(self) -> str:
        return f"Heartbeat(interval_s={self._interval})"  # never the URL

    async def run(self) -> None:
        while True:
            await self.beat()
            await asyncio.sleep(self._interval)

    async def beat(self) -> bool:
        try:
            ok = bool(self._healthy())
        except Exception:  # noqa: BLE001
            ok = False
        url = self._url if ok else f"{self._url}/fail"
        for attempt in range(self._retries + 1):
            try:
                r = await self._http.get(url)
                if r.status_code < 300:
                    self.sent += 1
                    return True
                err = f"HTTP {r.status_code}"
            except httpx.HTTPError as e:
                err = type(e).__name__  # not str(e): it can contain the URL
            if attempt < self._retries:
                await asyncio.sleep(min(10.0, 0.5 * 2**attempt) * (0.5 + random.random() / 2))
        self.failed += 1
        log.warning("heartbeat ping failed: %s", err)
        self._emit("heartbeat_failed", error=err, healthy=ok)
        return False

    async def close(self) -> None:
        await self._http.aclose()
