"""One advisor run: gather data (network, cache, files), rank, render, optionally send.

Separate process from trading (python -m fluyt advise). Imports nothing from fluyt.execution,
fluyt.risk or fluyt.brokers; tests/advisor/test_isolation.py enforces that.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import date

from fluyt.advisor.config import AdvisorConfig
from fluyt.advisor.models import DataError, Fund, SbnOffer, load_cache, load_fund_csv, load_sbn_csv, save_cache
from fluyt.advisor.pasardana import PasardanaClient, SourceError
from fluyt.advisor.report import render
from fluyt.advisor.scoring import Ranking, rank
from fluyt.monitoring.alerts import Alert, Severity, SinkError, TransientSinkError
from fluyt.monitoring.sinks import TelegramSink

log = logging.getLogger(__name__)
FetchFunds = Callable[[AdvisorConfig], Awaitable[list[Fund]]]


async def fetch_pasardana(cfg: AdvisorConfig) -> list[Fund]:
    async with PasardanaClient(cfg) as c:
        return await c.fetch()


@dataclass
class Result:
    text: str
    ranking: Ranking
    notes: list[str] = field(default_factory=list)
    sent: bool = False


async def gather(cfg: AdvisorConfig, *, offline: bool, fetch: FetchFunds | None = None,
                 clock: Callable[[], float] = time.time) -> tuple[list[Fund], list[SbnOffer], list[str]]:
    notes: list[str] = []
    funds: list[Fund] = []
    fetched = False
    if cfg.sources and not offline:
        try:
            funds = await (fetch or fetch_pasardana)(cfg)
            fetched = True
            if cfg.cache_file is not None:
                try:
                    await asyncio.to_thread(save_cache, cfg.cache_file, funds, clock())
                except OSError as e:
                    log.warning("advisor cache write failed: %r", e)
        except SourceError as e:
            notes.append(f"live fund data failed ({e}); using cache/files")
    if not fetched and cfg.cache_file is not None and cfg.cache_file.exists():
        try:
            funds, ts = load_cache(cfg.cache_file)
            age = (clock() - ts) / 86400
            if age > cfg.cache_max_age_days:
                notes.append(f"fund data is {age:.0f} days old")
        except (OSError, ValueError, KeyError, TypeError) as e:
            notes.append(f"fund cache unreadable: {type(e).__name__}")
    for p in cfg.fund_files:
        try:
            funds += load_fund_csv(p)
        except (OSError, DataError) as e:
            notes.append(f"fund file skipped: {e}")
    offers: list[SbnOffer] = []
    for p in cfg.sbn_files:
        try:
            offers += load_sbn_csv(p)
        except (OSError, DataError) as e:
            notes.append(f"SBN file skipped: {e}")
    if not funds:
        notes.append("no fund data at all (source blocked and no cache or fund_files)")
    return funds, offers, notes


async def send_telegram(text: str, sink: TelegramSink, retries: int = 3) -> None:
    alert = Alert(key="advisor", severity=Severity.INFO, title="Bonds & reksa dana picks",
                  detail=text, ts=time.time())
    for attempt in range(retries + 1):
        try:
            await sink.send(alert, "Fluyt advisor")
            return
        except TransientSinkError as e:
            if attempt >= retries:
                raise
            await asyncio.sleep(e.retry_after or 2.0 * 2**attempt)


async def run_once(cfg: AdvisorConfig, *, offline: bool = False, send: bool = False,
                   env: Mapping[str, str] | None = None, fetch: FetchFunds | None = None,
                   sink: TelegramSink | None = None, today: date | None = None,
                   clock: Callable[[], float] = time.time) -> Result:
    funds, offers, notes = await gather(cfg, offline=offline, fetch=fetch, clock=clock)
    today = today or date.today()
    ranking = rank(funds, offers, cfg, today)
    res = Result(render(ranking, cfg, today, notes), ranking, notes)
    if send and cfg.telegram:
        try:
            await send_telegram(res.text, sink or TelegramSink.from_env(env, min_severity=Severity.INFO))
            res.sent = True
        except (SinkError, ValueError) as e:  # ValueError: env not set
            log.error("advisor telegram send failed: %s", e)
    return res
