"""Replay feed: CSV parsing, publishing through the PriceBook, end-of-file modes, and the runtime /
CLI guards that keep it to paper + sim broker."""
from __future__ import annotations

import argparse
import asyncio
from decimal import Decimal as D
from pathlib import Path

import pytest

from fluyt.__main__ import with_replay
from fluyt.feeds.config import ReconnectConfig, ReplayConfig
from fluyt.feeds.replay import ReplayError, ReplayFeed, load_replay
from fluyt.instruments import Instrument
from fluyt.runtime import BrokerKind, StartupError, missing_env, preflight
from tests.feeds.conftest import T0, Clock

INS = {"BTCUSD": Instrument(venue="binance", venue_symbol="BTCUSDT", base_asset="BTC", quote_ccy="USDT"),
       "EURUSD": Instrument(venue="oanda", venue_symbol="EUR_USD", base_asset="EUR", quote_ccy="USD")}


def csv(tmp: Path, body: str) -> Path:
    p = tmp / "r.csv"
    p.write_text("t,symbol,bid,ask\n" + body)
    return p


def test_load_groups_by_t_and_keeps_venues_in_step(tmp_path: Path) -> None:
    p = csv(tmp_path, "1,BTCUSD,100,101\n1,EURUSD,1.1,1.2\n2,binance:USDCUSDT,0.99,1.01\n3,EURUSD,1.3,1.4\n")
    s = load_replay(p, INS)
    assert s["binance"] == [[("BTCUSDT", D(100), D(101))], [("USDCUSDT", D("0.99"), D("1.01"))], []]
    assert s["oanda"] == [[("EUR_USD", D("1.1"), D("1.2"))], [], [("EUR_USD", D("1.3"), D("1.4"))]]


@pytest.mark.parametrize("body,msg", [
    ("1,AAPL,1,2\n", "unknown symbol"), ("1,BTCUSD,x,2\n", "bad price"),
    ("1,BTCUSD,0,2\n", "positive"), ("1,BTCUSD,1\n", "4 columns"), ("", "no rows")])
def test_bad_files_refused(tmp_path: Path, body: str, msg: str) -> None:
    with pytest.raises(ReplayError, match=msg):
        load_replay(csv(tmp_path, body), INS)


def test_bad_header_and_missing_file(tmp_path: Path) -> None:
    (tmp_path / "h.csv").write_text("a,b,c,d\n1,BTCUSD,1,2\n")
    with pytest.raises(ReplayError, match="header"):
        load_replay(tmp_path / "h.csv", INS)
    with pytest.raises(ReplayError):
        load_replay(tmp_path / "nope.csv", INS)


def run_feed(steps, on_end: str, n_sleeps: int, start_step: int = 0):
    got: list[tuple[str, D, float]] = []
    clock = Clock()
    cfg = ReplayConfig(path=Path("x"), step_s=1, on_end=on_end, start_step=start_step)  # type: ignore[arg-type]
    slept = 0
    feed: ReplayFeed

    async def sleep(_s: float) -> None:
        nonlocal slept
        slept += 1
        clock.t += 1
        if slept >= n_sleeps:
            feed.stop()
        await asyncio.sleep(0)

    feed = ReplayFeed("binance", steps, cfg, lambda v, vs, b, a, ts: got.append((vs, b, ts)),
                      ReconnectConfig(), clock=clock, sleep=sleep)
    asyncio.run(asyncio.wait_for(feed.run(), 2))
    return got, feed


STEPS = [[("BTCUSDT", D(1), D(2))], [("BTCUSDT", D(3), D(4))]]


def test_publishes_each_step_stamped_with_local_clock_then_holds() -> None:
    got, feed = run_feed(STEPS, "hold", 4)
    assert [(b, ts) for _, b, ts in got] == [(D(1), T0), (D(3), T0 + 1), (D(3), T0 + 2), (D(3), T0 + 3)]
    assert feed.finished and feed.health.connected is False


def test_loop_and_start_step() -> None:
    got, _ = run_feed(STEPS, "loop", 3, start_step=1)
    assert [b for _, b, _ in got] == [D(3), D(1), D(3)]


def test_stop_publishes_nothing_more() -> None:
    got: list = []
    clock = Clock()
    cfg = ReplayConfig(path=Path("x"), step_s=0.001, on_end="stop")  # type: ignore[arg-type]
    feed = ReplayFeed("binance", STEPS, cfg, lambda *a: got.append(a), ReconnectConfig(), clock=clock)

    async def go() -> None:
        t = asyncio.create_task(feed.run())
        await asyncio.sleep(0.05)
        assert feed.finished and len(got) == 2
        feed.stop()
        await asyncio.wait_for(t, 1)

    asyncio.run(go())


def test_replay_only_with_paper_and_sim(tmp_path: Path) -> None:
    from tests.test_runtime import mk_app
    p = csv(tmp_path, "1,BTCUSD,100,101\n")
    app = mk_app(tmp_path)
    rapp = with_replay(app, argparse.Namespace(replay=str(p), replay_step=0.5, replay_end="stop"))
    assert rapp.feeds.replay == ReplayConfig(path=p, step_s=0.5, on_end="stop")
    preflight(rapp, BrokerKind.SIM, confirm_live=False)
    with pytest.raises(StartupError, match="--broker sim"):
        preflight(rapp, BrokerKind.BINANCE, confirm_live=False)
    with pytest.raises(StartupError, match="need --replay"):
        with_replay(app, argparse.Namespace(replay=None, replay_step=1.0, replay_end=None))
    assert with_replay(app, argparse.Namespace(replay=None, replay_step=None, replay_end=None)) is app


def test_replay_needs_no_oanda_credentials_for_the_price_stream() -> None:
    from tests.feeds.test_manager import _fx_app
    app = _fx_app()
    assert missing_env(app, BrokerKind.SIM, {})  # live OANDA stream needs the token
    rapp = app.model_copy(update={"feeds": app.feeds.model_copy(
        update={"replay": ReplayConfig(path=Path("x"))})})  # type: ignore[arg-type]
    assert missing_env(rapp, BrokerKind.SIM, {}) == []
