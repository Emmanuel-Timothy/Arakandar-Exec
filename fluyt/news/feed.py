"""NewsFeed: one asyncio task that keeps the EventCalendar current. Never on the order path.

Startup: load the cache file (last good calendar) and the hand-made files. Loop: fetch each
network source with a per-attempt timeout and backoff, parse, merge with the files, swap the
events into the calendar, save the cache. A failed refresh keeps the previous events and retries
after retry_s; the calendar goes stale after stale_after_s without a success (see NewsConfig).
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable

import httpx

from fluyt.feeds.events import EventCallback, FeedEvent, FeedEventKind, safe_emitter
from fluyt.news import forexfactory
from fluyt.news.calendar import CalendarEvent, EventCalendar, load_cache, load_csv, save_cache
from fluyt.news.config import NewsConfig

log = logging.getLogger(__name__)
FEED = "news"
Fetch = Callable[[str, float], Awaitable[bytes]]


async def http_get(url: str, timeout: float) -> bytes:
    async with httpx.AsyncClient(timeout=timeout, follow_redirects=True,
                                 headers={"User-Agent": "fluyt-calendar/0.1"}) as c:
        r = await c.get(url)
        r.raise_for_status()
        return r.content


def merge(old: list[CalendarEvent], new: list[CalendarEvent], source: str) -> list[CalendarEvent]:
    """Replace `source` events from the first fetched event on; keep older ones (and other sources).
    An empty fetch drops the source's events. An event the source moved earlier is replaced; one
    moved before the first fetched event of the week cannot be, and lingers as an extra
    (conservative) blackout until it ages out."""
    if not new:
        return [e for e in old if e.source != source] + new
    start = min(e.ts for e in new)
    return [e for e in old if e.source != source or e.ts < start] + new


class NewsFeed:
    def __init__(self, cfg: NewsConfig, calendar: EventCalendar, *, on_event: EventCallback | None = None,
                 fetch: Fetch | None = None, clock: Callable[[], float] = time.time) -> None:
        self.cfg, self.calendar = cfg, calendar
        self._fetch, self._clock = fetch, clock
        self._emit = safe_emitter(on_event)
        self._net: list[CalendarEvent] = []  # events from network sources (+ cache)
        self._ok = True

    def load_startup(self) -> None:
        """Sync, at build time: cache + files, so the gate is protected before the first fetch.
        A broken hand-made file raises (refuse to start); a broken cache is ignored."""
        refreshed = None
        if self.cfg.cache_file is not None and self.cfg.cache_file.exists():
            try:
                self._net, refreshed = load_cache(self.cfg.cache_file)
                self._net = [e for e in self._net if e.source != "file"]
            except Exception as e:  # noqa: BLE001 - a cache is only a head start
                log.warning("news cache %s unreadable, ignoring: %r", self.cfg.cache_file, e)
        self.calendar.set_events(self._net + self._files(), refreshed)

    def _files(self) -> list[CalendarEvent]:
        out: list[CalendarEvent] = []
        for p in self.cfg.files:
            out += load_csv(p)
        return out

    async def _get(self, url: str) -> bytes:
        attempt = 0
        while True:
            try:
                fetch = self._fetch or http_get  # looked up per call (tests swap http_get)
                return await asyncio.wait_for(fetch(url, self.cfg.http_timeout_s),
                                              self.cfg.http_timeout_s * 1.5)
            except (httpx.HTTPError, TimeoutError, OSError):
                if attempt >= self.cfg.http_retries:
                    raise
            await asyncio.sleep(min(60.0, 2.0 * 2**attempt) * (0.5 + random.random() / 2))
            attempt += 1

    async def refresh(self) -> bool:
        """One refresh of every source. True if all network sources succeeded."""
        ok, err = True, ""
        net = list(self._net)
        for src in self.cfg.sources:
            try:
                if src == "forexfactory":
                    got = forexfactory.parse(await self._get(self.cfg.forexfactory_url))
                    if not got:  # a real week always has events: treat as a bad response
                        raise forexfactory.CalendarFormatError("empty calendar")
                    net = merge(net, got, src)
            except Exception as e:  # noqa: BLE001 - keep the old calendar, report, retry later
                ok, err = False, f"{src}: {type(e).__name__}: {e}"[:300]
        try:
            files = await asyncio.to_thread(self._files)
        except Exception as e:  # noqa: BLE001 - keep the previous file events
            ok, err = False, f"files: {e}"[:300]
            files = [e for e in self.calendar.events if e.source == "file"]
        now = self._clock()
        self._net = [e for e in net if e.ts >= now - 8 * 86400]  # drop old weeks
        refreshed = now if ok and self.cfg.sources else None
        self.calendar.set_events(self._net + files, refreshed)
        self.calendar.last_error = "" if ok else err
        if ok and self.cfg.cache_file is not None:
            try:
                await asyncio.to_thread(save_cache, self.cfg.cache_file, self._net, self.calendar.refreshed_ts)
            except OSError as e:
                log.warning("news cache write failed: %r", e)
        if ok != self._ok:
            self._emit(FeedEvent(now, FEED, FeedEventKind.CONNECTED if ok else FeedEventKind.ERROR,
                                 None, "calendar refreshed" if ok else err))
        elif not ok:
            log.warning("news calendar refresh failed: %s", err)
        self._ok = ok
        return ok

    async def run(self) -> None:
        while True:
            ok = await self.refresh()
            await asyncio.sleep(self.cfg.refresh_s if ok else self.cfg.retry_s)
