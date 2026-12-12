"""Trading-session calendar per instrument (`Instrument.hours`). Used to tell a closed market from a
dead feed: stale-price ALERTS are suppressed while a market is closed. Trading itself needs no
calendar: no fresh tick -> the risk gate rejects the order as stale (fail closed).

Sessions (New York time, which is how the FX market defines its week):
  24x7    always open (crypto)
  fx      Sunday 17:00 -> Friday 17:00
  metals  Sunday 18:00 -> Friday 17:00, closed 17:00-18:00 every weekday (OANDA XAU/XAG)
Public holidays (Christmas, New Year) are NOT modelled: expect stale alerts on those days.
"""
from __future__ import annotations

from datetime import datetime
from typing import Literal
from zoneinfo import ZoneInfo

Hours = Literal["24x7", "fx", "metals"]
NY = ZoneInfo("America/New_York")
MON, FRI, SAT, SUN = 0, 4, 5, 6


def _open_at(hours: Hours, ts: float) -> bool:
    if hours == "24x7":
        return True
    t = datetime.fromtimestamp(ts, NY)
    wd, h = t.weekday(), t.hour
    if wd == SAT or (wd == FRI and h >= 17):
        return False
    if hours == "fx":
        return not (wd == SUN and h < 17)
    if wd == SUN:
        return h >= 18
    return h != 17  # metals daily break 17:00-18:00


def is_open(hours: Hours, ts: float, open_grace_s: float = 0.0) -> bool:
    """True when the session is open at ts AND was already open open_grace_s earlier (so the first
    minutes after a reopen, before prices flow, still count as closed for alerting)."""
    return _open_at(hours, ts) and (open_grace_s <= 0 or _open_at(hours, ts - open_grace_s))
