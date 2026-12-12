"""NewsFeed: refresh, merge, failure keeps the old calendar, cache + files at startup, events."""
from __future__ import annotations

import asyncio

import httpx
import pytest

from fluyt.feeds.events import FeedEventKind
from fluyt.models import AssetClass
from fluyt.news.calendar import CalendarEvent, Impact, build_calendar
from fluyt.news.config import NewsConfig
from fluyt.news.feed import NewsFeed, merge
from tests.news.test_calendar import FF, INS, SYMS, T


class Src:
    def __init__(self, *bodies):
        self.bodies, self.calls = list(bodies), 0

    async def __call__(self, url, timeout):
        self.calls += 1
        b = self.bodies.pop(0) if len(self.bodies) > 1 else self.bodies[0]
        if isinstance(b, Exception):
            raise b
        return b


def mk(tmp_path, src, **kw):
    kw.setdefault("cache_file", tmp_path / "cal.json")
    cfg = NewsConfig(enabled=True, http_retries=0, **kw)
    now = [T - 86400]
    c = build_calendar(cfg, INS, SYMS, clock=lambda: now[0])
    seen = []
    f = NewsFeed(cfg, c, on_event=seen.append, fetch=src, clock=lambda: now[0])
    return f, c, seen, now


def test_refresh_loads_events_and_cache(tmp_path):
    f, c, _, _ = mk(tmp_path, Src(FF.encode()))
    assert asyncio.run(f.refresh())
    assert [e.title for e in c.events] == ["FOMC Statement"]  # min_impact high
    assert c.refreshed_ts == T - 86400 and c.reason("EURUSD", AssetClass.FX, T)
    f2, c2, _, _ = mk(tmp_path, Src(b"x"))
    f2.load_startup()  # a restart is protected before the first fetch
    assert c2.reason("EURUSD", AssetClass.FX, T) and c2.refreshed_ts == T - 86400


def test_failed_refresh_keeps_events_and_reports_once(tmp_path):
    src = Src(FF.encode(), b"<html>Request Denied</html>")
    f, c, seen, _ = mk(tmp_path, src)
    assert asyncio.run(f.refresh())
    assert not asyncio.run(f.refresh()) and not asyncio.run(f.refresh())
    assert c.reason("EURUSD", AssetClass.FX, T) and "Request Denied" in c.last_error
    assert [e.kind for e in seen] == [FeedEventKind.ERROR]
    src.bodies = [FF.encode()]
    assert asyncio.run(f.refresh())
    assert [e.kind for e in seen] == [FeedEventKind.ERROR, FeedEventKind.CONNECTED] and not c.last_error


def test_http_errors_are_retried(tmp_path, monkeypatch):
    async def nosleep(_):
        return None
    monkeypatch.setattr("fluyt.news.feed.asyncio.sleep", nosleep)
    src = Src(httpx.ConnectError("down"), FF.encode())
    cfg = NewsConfig(enabled=True, http_retries=2, cache_file=None)
    c = build_calendar(cfg, INS, SYMS)
    f = NewsFeed(cfg, c, fetch=src)
    assert asyncio.run(f.refresh()) and src.calls == 2


def test_files_merge_and_reload(tmp_path):
    p = tmp_path / "ev.csv"
    p.write_text("time_utc,currency,impact,title\n2026-12-20T00:00:00Z,CRYPTO,high,Exchange upgrade\n")
    f, c, _, _ = mk(tmp_path, Src(FF.encode()), files=[p])
    f.load_startup()
    assert [e.title for e in c.events] == ["Exchange upgrade"]
    asyncio.run(f.refresh())
    assert {e.title for e in c.events} == {"FOMC Statement", "Exchange upgrade"}
    p.write_text("time_utc,currency,impact,title\nbroken\n")  # bad edit: keep the old file events
    assert not asyncio.run(f.refresh())
    assert {e.title for e in c.events} == {"FOMC Statement", "Exchange upgrade"}


def test_bad_file_refuses_startup(tmp_path):
    p = tmp_path / "ev.csv"
    p.write_text("time_utc,currency,impact,title\nnope,USD,high,x\n")
    f, _, _, _ = mk(tmp_path, Src(b"[]"), files=[p])
    with pytest.raises(ValueError):
        f.load_startup()


def test_corrupt_cache_is_ignored(tmp_path):
    (tmp_path / "cal.json").write_text("{")
    f, c, _, _ = mk(tmp_path, Src(b"[]"))
    f.load_startup()
    assert c.events == ()


def test_merge_replaces_from_first_new_event():
    def e(title, ts, src="forexfactory"):
        return CalendarEvent(ts, "USD", Impact.HIGH, title, src)
    old = [e("last week", T - 7 * 86400), e("cancelled", T + 3600), e("mine", T + 3600, "file")]
    out = merge(old, [e("FOMC", T), e("CPI", T + 86400)], "forexfactory")
    assert sorted(x.title for x in out) == ["CPI", "FOMC", "last week", "mine"]
    assert merge(old, [], "forexfactory") == [old[2]]


def test_run_loop_survives_failures(tmp_path):
    f, c, _, _ = mk(tmp_path, Src(RuntimeError("boom")), refresh_s=0.01, retry_s=0.01)

    async def go():
        t = asyncio.create_task(f.run())
        await asyncio.sleep(0.05)
        assert not t.done()
        t.cancel()
    asyncio.run(go())
    assert "boom" in c.last_error


def test_empty_week_is_a_failed_refresh(tmp_path):
    f, c, _, _ = mk(tmp_path, Src(FF.encode(), b"[]"))
    asyncio.run(f.refresh())
    assert not asyncio.run(f.refresh()) and c.events and "empty" in c.last_error
