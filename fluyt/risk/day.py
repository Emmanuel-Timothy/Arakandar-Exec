"""Trading-day key for the daily loss limit. The day rolls at risk.day_rollover_utc (HH:MM UTC)."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta


def parse_hhmm(s: str) -> timedelta:
    h, _, m = s.partition(":")
    hh, mm = int(h), int(m)
    if not (0 <= hh < 24 and 0 <= mm < 60) or len(m) != 2:
        raise ValueError(f"expected HH:MM, got {s!r}")
    return timedelta(hours=hh, minutes=mm)


def day_key(ts: float, rollover_utc: str = "00:00") -> str:
    """ISO date of the trading day containing ts. With rollover 22:00, 22:00 UTC on Jan 1 starts
    the trading day keyed Jan 2."""
    shift = parse_hhmm(rollover_utc)
    d = datetime.fromtimestamp(ts, UTC) - shift + (timedelta(days=1) if shift else timedelta())
    return d.date().isoformat()
