"""Feed status events for monitoring. Each state transition fires once."""
from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

log = logging.getLogger(__name__)


class FeedEventKind(StrEnum):
    CONNECTED = "connected"
    DISCONNECTED = "disconnected"
    RECONNECTING = "reconnecting"
    SYMBOL_STALE = "symbol_stale"
    SYMBOL_RECOVERED = "symbol_recovered"
    FEED_SILENT = "feed_silent"  # always followed by a forced reconnect; cleared by CONNECTED
    FX_UNAVAILABLE = "fx_unavailable"
    FX_RECOVERED = "fx_recovered"
    MARKET_CLOSED = "market_closed"  # session closed (Instrument.hours): stale alerts paused
    MARKET_OPEN = "market_open"
    ERROR = "error"


@dataclass(frozen=True, slots=True)
class FeedEvent:
    ts: float
    feed: str  # feed name ("binance"), or "fx" / "book"
    kind: FeedEventKind
    symbol: str | None = None  # internal symbol, or currency for fx events
    detail: str = ""


EventCallback = Callable[[FeedEvent], None]


def safe_emitter(cb: EventCallback | None) -> EventCallback:
    """Wrap a monitoring callback so it can never break a feed."""

    def emit(ev: FeedEvent) -> None:
        if ev.kind in (FeedEventKind.ERROR, FeedEventKind.FEED_SILENT, FeedEventKind.FX_UNAVAILABLE,
                       FeedEventKind.SYMBOL_STALE):
            log.warning("feed event %s %s %s %s", ev.feed, ev.kind, ev.symbol or "", ev.detail)
        if cb is None:
            return
        try:
            cb(ev)
        except Exception:
            log.exception("feed event callback failed")

    return emit
