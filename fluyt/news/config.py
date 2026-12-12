"""News section of the Fluyt config (`news:` in config/fluyt.yaml). No secrets: the sources are
free and need no key.

When enabled, the risk gate refuses NEW entries (orders that open or grow a position) in a symbol
from before_s ahead of a scheduled high-impact event that touches one of its currencies until
after_s past it. Exits and reductions always pass. Nothing is flattened.
"""
from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from fluyt.models import AssetClass

ImpactName = Literal["low", "medium", "high"]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class EventWindow(_Strict):
    """Blackout around events whose title matches `match` (case-insensitive regex). First match
    in news.windows wins; events matching none use news.before_s / news.after_s."""
    match: str = Field(min_length=1)
    before_s: float = Field(ge=0)
    after_s: float = Field(ge=0)


_DEFAULT_WINDOWS = (
    # Rate decisions: the statement, then the press conference ~30 min later, move markets for an hour+.
    EventWindow(match=r"FOMC|Federal Funds Rate|Rate Decision|Cash Rate|Rate Statement|Monetary Policy",
                before_s=1800, after_s=3600),
    EventWindow(match=r"Non-Farm|Nonfarm|CPI", before_s=900, after_s=1800),
)


class NewsConfig(_Strict):
    enabled: bool = False
    # forexfactory: free weekly JSON (all G10 currencies, impact rated). Not reachable from the
    # cloud sandbox; works from a normal internet connection.
    sources: list[Literal["forexfactory"]] = ["forexfactory"]
    forexfactory_url: str = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
    # Extra events you add by hand (crypto events, holidays, backtest history). CSV columns:
    # time_utc (ISO 8601), currency (USD / EUR / BTC / CRYPTO / ALL ...), impact, title.
    # Re-read on every refresh, so edits apply without a restart.
    files: list[Path] = []
    min_impact: ImpactName = "high"
    before_s: float = Field(default=900.0, ge=0)
    after_s: float = Field(default=900.0, ge=0)
    windows: list[EventWindow] = list(_DEFAULT_WINDOWS)
    # Venue quote currencies that count as another currency for matching (USDT-quoted BTC reacts
    # to USD news).
    currency_aliases: dict[str, str] = {"USDT": "USD", "USDC": "USD"}
    # Extra event currencies per asset class, e.g. {stock: [USD]} for US stocks.
    class_currencies: dict[AssetClass, list[str]] = {}
    refresh_s: float = Field(default=3600.0, gt=0)  # ForexFactory asks clients not to poll hard
    retry_s: float = Field(default=600.0, gt=0)  # after a failed refresh
    http_timeout_s: float = Field(default=10.0, gt=0)
    http_retries: int = Field(default=2, ge=0)
    cache_file: Path | None = Path("state/news_calendar.json")  # last good calendar, survives restarts
    # No successful refresh for this long -> calendar is stale. block_entries: treat every symbol
    # as in a blackout until a refresh succeeds (safe default). warn: alert only.
    stale_after_s: float = Field(default=129_600.0, gt=0)  # 36 h
    on_stale: Literal["block_entries", "warn"] = "block_entries"

    @model_validator(mode="after")
    def _check(self) -> NewsConfig:
        import re
        for w in self.windows:
            try:
                re.compile(w.match)
            except re.error as e:
                raise ValueError(f"news.windows match {w.match!r}: {e}") from None
        if self.enabled and not self.sources and not self.files:
            raise ValueError("news.enabled needs at least one of news.sources or news.files")
        return self
