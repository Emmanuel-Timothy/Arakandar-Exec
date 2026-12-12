"""ForexFactory weekly calendar (free JSON mirror at nfs.faireconomy.media).

Format: a JSON array of {"title", "country" (currency code or "All"), "date" (ISO 8601 with
offset), "impact" ("High" | "Medium" | "Low" | "Holiday"), "forecast", "previous"}. When polled too
often the host answers with an HTML page instead, which parse() rejects.
"""
from __future__ import annotations

import json
import logging

from fluyt.news.calendar import CalendarEvent, Impact, parse_time

log = logging.getLogger(__name__)
SOURCE = "forexfactory"


class CalendarFormatError(ValueError):
    pass


def parse(body: bytes | str) -> list[CalendarEvent]:
    """Raises CalendarFormatError if the body is not the expected array. Single malformed rows
    are skipped and logged; a body where no row parses is an error."""
    try:
        data = json.loads(body)
    except ValueError as e:
        snippet = (body[:80] if isinstance(body, str) else body[:80].decode("utf-8", "replace"))
        raise CalendarFormatError(f"not JSON (rate limited?): {snippet!r}") from e
    if not isinstance(data, list):
        raise CalendarFormatError(f"expected a JSON array, got {type(data).__name__}")
    out: list[CalendarEvent] = []
    bad = 0
    for r in data:
        try:
            out.append(CalendarEvent(parse_time(r["date"]), str(r["country"]).strip().upper(),
                                     Impact.parse(r["impact"]), str(r["title"]).strip(), SOURCE))
        except (KeyError, ValueError, TypeError, AttributeError):
            bad += 1
    if bad:
        log.warning("forexfactory: skipped %d malformed row(s) of %d", bad, len(data))
    if data and not out:
        raise CalendarFormatError("no row could be parsed")
    return out
