"""External dead-man heartbeat."""
from __future__ import annotations

import asyncio

import httpx
import pytest

from fluyt.monitoring.heartbeat import Heartbeat

URL = "https://hc-ping.example/abc-secret-uuid"


def mk(handler, healthy=lambda: True, retries=1, events=None):
    return Heartbeat(URL, interval_s=60, timeout_s=1, retries=retries, healthy=healthy,
                     emit=(lambda ev, **k: events.append((ev, k))) if events is not None else None,
                     transport=httpx.MockTransport(handler))


def test_healthy_pings_url_unhealthy_pings_fail():
    seen = []

    def h(req):
        seen.append(str(req.url))
        return httpx.Response(200)
    state = {"ok": True}
    hb = mk(h, healthy=lambda: state["ok"])

    async def go():
        assert await hb.beat()
        state["ok"] = False
        assert await hb.beat()
        await hb.close()
    asyncio.run(go())
    assert seen == [URL, URL + "/fail"]


def test_health_check_raising_counts_as_unhealthy():
    seen = []
    hb = mk(lambda r: seen.append(str(r.url)) or httpx.Response(200),
            healthy=lambda: 1 / 0)
    asyncio.run(hb.beat())
    assert seen == [URL + "/fail"]


def test_failure_retries_then_emits_without_url():
    calls, events = [], []

    def h(req):
        calls.append(1)
        raise httpx.ConnectError(f"cannot reach {URL}")
    hb = mk(h, retries=2, events=events)
    assert asyncio.run(hb.beat()) is False
    assert len(calls) == 3 and hb.failed == 1
    [(ev, data)] = events
    assert ev == "heartbeat_failed" and "secret" not in repr(data)


def test_non_2xx_is_failure():
    hb = mk(lambda r: httpx.Response(500), retries=0)
    assert asyncio.run(hb.beat()) is False


def test_url_must_be_https_and_is_never_in_repr():
    with pytest.raises(ValueError):
        Heartbeat("http://x", interval_s=1, timeout_s=1, retries=0, healthy=lambda: True)
    assert "secret" not in repr(mk(lambda r: httpx.Response(200)))
