"""Scheduled-event calendar and the news blackout the risk gate asks about.

EventCalendar.reason(symbol, asset_class, now) is called by RiskGate.check() for every NEW entry.
It is synchronous, in-memory and does no I/O: the async NewsFeed swaps in a new event tuple when a
refresh succeeds. Matching: an event touches a symbol when its currency is one of the symbol's
currencies (instrument base asset and quote currency, after currency_aliases, plus
class_currencies), equals the symbol's asset class name (CRYPTO, FX, ...), or is ALL.
"""
from __future__ import annotations

import bisect
import csv
import json
import os
import re
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import IntEnum
from pathlib import Path

from fluyt.instruments import Instrument
from fluyt.models import AssetClass
from fluyt.news.config import NewsConfig


class Impact(IntEnum):
    HOLIDAY = 0
    LOW = 1
    MEDIUM = 2
    HIGH = 3

    @classmethod
    def parse(cls, s: str) -> Impact:
        return cls[s.strip().upper()]


@dataclass(frozen=True, slots=True)
class CalendarEvent:
    ts: float  # epoch seconds UTC
    currency: str  # upper case: USD, EUR, BTC, CRYPTO, ALL ...
    impact: Impact
    title: str
    source: str = "file"

    def label(self) -> str:
        t = datetime.fromtimestamp(self.ts, UTC).strftime("%a %d %b %H:%M UTC")
        return f"{self.currency} {self.title} ({t})"


def parse_time(s: str) -> float:
    """ISO 8601 -> epoch seconds. A time without an offset is UTC."""
    dt = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.timestamp()


def load_csv(path: Path) -> list[CalendarEvent]:
    """Hand-made events: time_utc,currency,impact,title. Bad rows raise ValueError (a typo in a
    safety file should be loud, not silently skipped)."""
    out: list[CalendarEvent] = []
    with path.open(newline="") as f:
        for n, row in enumerate(csv.DictReader(f), start=2):
            try:
                out.append(CalendarEvent(parse_time(row["time_utc"]), row["currency"].strip().upper(),
                                         Impact.parse(row["impact"]), row["title"].strip(), "file"))
            except (KeyError, ValueError, AttributeError) as e:
                raise ValueError(f"{path}:{n}: bad event row {row!r}: {e!r}") from None
    return out


def save_cache(path: Path, events: Iterable[CalendarEvent], refreshed_ts: float | None) -> None:
    """Atomic write of the last good calendar."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps({"refreshed_ts": refreshed_ts, "events": [
        {"ts": e.ts, "currency": e.currency, "impact": e.impact.name.lower(), "title": e.title,
         "source": e.source} for e in events]}))
    os.replace(tmp, path)


def load_cache(path: Path) -> tuple[list[CalendarEvent], float | None]:
    d = json.loads(path.read_text())
    ev = [CalendarEvent(float(r["ts"]), str(r["currency"]), Impact.parse(r["impact"]), str(r["title"]),
                        str(r.get("source", "cache"))) for r in d["events"]]
    r = d.get("refreshed_ts")
    return ev, None if r is None else float(r)


def symbol_tags(instruments: Mapping[str, Instrument], symbols: Mapping[str, AssetClass],
                cfg: NewsConfig) -> dict[str, frozenset[str]]:
    """symbol -> event currencies / tags that touch it."""
    al = {k.upper(): v.upper() for k, v in cfg.currency_aliases.items()}
    out: dict[str, frozenset[str]] = {}
    for sym, ac in symbols.items():
        tags = {ac.value.upper(), "ALL"} | {c.upper() for c in cfg.class_currencies.get(ac, [])}
        ins = instruments.get(sym)
        if ins is not None:
            for c in (ins.base_asset.upper(), ins.quote_ccy.upper()):
                tags |= {c, al.get(c, c)}
        out[sym] = frozenset(tags)
    return out


class EventCalendar:
    def __init__(self, cfg: NewsConfig, tags: Mapping[str, frozenset[str]], *,
                 check_stale: bool = True, clock: Callable[[], float] = time.time) -> None:
        self.cfg = cfg
        self._tags = dict(tags)
        self._check_stale = check_stale and bool(cfg.sources)
        self._windows = [(re.compile(w.match, re.IGNORECASE), w.before_s, w.after_s) for w in cfg.windows]
        self._max_before = max([cfg.before_s, *(w.before_s for w in cfg.windows)])
        self._max_after = max([cfg.after_s, *(w.after_s for w in cfg.windows)])
        self._min_impact = Impact.parse(cfg.min_impact)
        self._ts: list[float] = []
        self._events: tuple[CalendarEvent, ...] = ()
        self.refreshed_ts: float | None = None  # last successful network refresh
        self._created = clock()
        self.last_error: str = ""

    # ---------- updates (feed task / startup) ----------

    def set_events(self, events: Iterable[CalendarEvent], refreshed_ts: float | None = None) -> None:
        ev = tuple(sorted((e for e in events if e.impact >= self._min_impact), key=lambda e: e.ts))
        self._events, self._ts = ev, [e.ts for e in ev]  # one assignment each, same thread
        if refreshed_ts is not None:
            self.refreshed_ts = refreshed_ts

    @property
    def events(self) -> tuple[CalendarEvent, ...]:
        return self._events

    def window(self, e: CalendarEvent) -> tuple[float, float]:
        for rx, b, a in self._windows:
            if rx.search(e.title):
                return b, a
        return self.cfg.before_s, self.cfg.after_s

    # ---------- queries (risk gate, monitor) ----------

    def stale_reason(self, now: float) -> str | None:
        if not self._check_stale:
            return None
        since = self.refreshed_ts if self.refreshed_ts is not None else self._created
        if now - since <= self.cfg.stale_after_s:
            return None
        what = ("never refreshed" if self.refreshed_ts is None
                else f"last refresh {(now - self.refreshed_ts) / 3600:.1f}h ago")
        err = f"; last error: {self.last_error}" if self.last_error else ""
        return f"news calendar stale ({what}{err})"

    def active(self, now: float, tags: frozenset[str] | None = None) -> list[CalendarEvent]:
        """Events whose blackout covers `now` (optionally only those touching `tags`)."""
        lo = bisect.bisect_left(self._ts, now - self._max_after)
        hi = bisect.bisect_right(self._ts, now + self._max_before)
        out = []
        for e in self._events[lo:hi]:
            if tags is not None and e.currency not in tags:
                continue
            b, a = self.window(e)
            if e.ts - b <= now <= e.ts + a:
                out.append(e)
        return out

    def upcoming(self, now: float, horizon_s: float) -> list[CalendarEvent]:
        lo = bisect.bisect_left(self._ts, now)
        hi = bisect.bisect_right(self._ts, now + horizon_s)
        return list(self._events[lo:hi])

    def symbols_for(self, e: CalendarEvent) -> list[str]:
        """Configured symbols an event blocks."""
        return sorted(s for s, tags in self._tags.items() if e.currency in tags)

    def reason(self, symbol: str, asset_class: AssetClass, now: float) -> str | None:
        """Why a new entry in symbol must wait, or None. Unknown symbols match their class + ALL."""
        tags = self._tags.get(symbol) or frozenset({asset_class.value.upper(), "ALL"})
        hits = self.active(now, tags)
        if hits:
            e = hits[0]
            b, a = self.window(e)
            more = f" (+{len(hits) - 1} more)" if len(hits) > 1 else ""
            return (f"news blackout: {e.label()}{more}, entries paused {b / 60:.0f}m before to "
                    f"{a / 60:.0f}m after")
        if self.cfg.on_stale == "block_entries":
            return self.stale_reason(now)
        return None


def build_calendar(cfg: NewsConfig, instruments: Mapping[str, Instrument],
                   symbols: Mapping[str, AssetClass], *, check_stale: bool = True,
                   clock: Callable[[], float] = time.time) -> EventCalendar:
    return EventCalendar(cfg, symbol_tags(instruments, symbols, cfg), check_stale=check_stale, clock=clock)
