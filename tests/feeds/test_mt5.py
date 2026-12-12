"""MT5 polling feed against the in-memory MetaTrader5 stand-in."""
from __future__ import annotations

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace as NS

import pytest

from fluyt.feeds.base import Reconnect
from fluyt.feeds.config import Mt5FeedConfig, ReconnectConfig
from fluyt.feeds.mt5 import Mt5Feed
from fluyt.mt5 import Mt5AccountError, Mt5Session, credentials
from tests.brokers.fake_mt5 import ENV, FakeMt5


class Clock:
    def __init__(self) -> None:
        self.t = 1_800_000_000.0

    def __call__(self) -> float:
        return self.t


def mk(fake: FakeMt5 | None = None, **cfg):
    fake = fake or FakeMt5()
    quotes: list[tuple[str, D, D, float]] = []
    clock = Clock()
    feed = Mt5Feed(["EURUSD", "XAUUSD"], Mt5FeedConfig(**{"poll_interval_s": 0.01, **cfg}),
                   Mt5Session(credentials(ENV, live=False), module=fake),
                   lambda v, s, b, a, ts: quotes.append((s, b, a, ts)), ReconnectConfig(), clock=clock)
    return feed, fake, quotes, clock


def test_publishes_changes_and_restamps_unchanged_until_max_age():
    feed, fake, quotes, clock = mk(restamp_max_age_s=10)
    feed.handle({"EURUSD": fake.ticks["EURUSD"], "XAUUSD": None})
    assert quotes == [("EURUSD", D("1.1"), D("1.1001"), clock.t)]
    clock.t += 5
    feed.handle({"EURUSD": fake.ticks["EURUSD"]})  # unchanged, terminal answered: still current
    assert quotes[-1][3] == clock.t and len(quotes) == 2
    clock.t += 6
    feed.handle({"EURUSD": fake.ticks["EURUSD"]})  # 11s since it last changed: let it go stale
    assert len(quotes) == 2
    feed.handle({"EURUSD": NS(bid=1.2, ask=1.2001, time_msc=2)})
    assert quotes[-1][1] == D("1.2")


def test_zero_or_bad_ticks_not_published():
    feed, _, quotes, _ = mk()
    feed.handle({"EURUSD": NS(bid=0.0, ask=0.0, time_msc=1), "XAUUSD": NS(bid="x", ask=1, time_msc=1)})
    assert quotes == [] and feed.health.bad_messages == 1


async def test_session_polls_off_loop_and_reconnects_when_terminal_disconnects():
    feed, fake, quotes, _ = mk()
    task = asyncio.ensure_future(feed._session())
    await asyncio.sleep(0.05)
    assert feed.health.connected and quotes and any(t.startswith("fluyt-mt5") for t in fake.threads)
    fake.terminal.connected = False
    with pytest.raises(Reconnect, match="not connected"):
        await asyncio.wait_for(task, 1)


async def test_session_missing_symbol_and_wrong_account():
    fake = FakeMt5()
    del fake.symbols["XAUUSD"]
    feed, *_ = mk(fake)
    with pytest.raises(RuntimeError, match="not available"):
        await feed._session()
    fake2 = FakeMt5()
    fake2.account.trade_mode = 2  # real account with a paper config
    feed2, *_ = mk(fake2)
    with pytest.raises(Mt5AccountError):
        await feed2._session()
