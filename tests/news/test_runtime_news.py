"""Runtime wiring: news.enabled builds the calendar, the gate blocks entries, monitor alerts."""
from __future__ import annotations

import asyncio
import json
import time
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from fluyt.execution import ExecStatus
from fluyt.manual import ManualOrderSpec, place_test_order
from fluyt.models import Side
from fluyt.monitoring import LogAlertSink
from fluyt.runtime import Runtime, StartupError
from tests.test_runtime import mk_app, mk_rt, ticks


def ff_now(title="FOMC Statement", cur="USD", dt=0.0) -> bytes:
    d = datetime.fromtimestamp(time.time() + dt, UTC).isoformat()
    return json.dumps([{"title": title, "country": cur, "date": d, "impact": "High"}]).encode()


def news_app(tmp, **kw):
    return mk_app(tmp, news={"enabled": True, "cache_file": str(tmp / "cal.json"), **kw})


class Rec(LogAlertSink):
    def __init__(self):
        super().__init__()
        self.got = []

    async def send(self, alert, prefix):
        self.got.append(alert)


def run_order(rt, sink=None):
    async def go():
        await rt.start()
        try:
            assert await rt.wait_for_price("BTCUSD", 5)
            for _ in range(50):  # the news task's first refresh
                if rt.calendar.refreshed_ts is not None:
                    break
                await asyncio.sleep(0.01)
            rep = await place_test_order(rt.app, rt.executor, rt.feeds.book,
                                         ManualOrderSpec("BTCUSD", Side.BUY, Decimal("0.1")))
            rt.monitor.check_all()
            await asyncio.sleep(0.05)
        finally:
            await rt.shutdown("test")
        return rep
    return asyncio.run(go())


def test_blackout_rejects_entry_end_to_end(tmp_path):
    async def fetch(url, timeout):
        return ff_now()
    sink = Rec()
    rt = Runtime(news_app(tmp_path), env={}, feed_connect=ticks(), news_fetch=fetch, alert_sinks=[sink])
    assert rt.gate.blackout is rt.calendar
    rep = run_order(rt)
    assert rep[0].status is ExecStatus.REJECTED and "news blackout" in rep[0].reason
    assert any("News blackout" in a.title for a in sink.got)
    assert (tmp_path / "cal.json").exists()


def test_unrelated_event_lets_entry_through(tmp_path):
    async def fetch(url, timeout):
        return ff_now(cur="JPY")
    rt = mk_rt(tmp_path, app=news_app(tmp_path), news_fetch=fetch)
    assert run_order(rt)[0].status is ExecStatus.FILLED


def test_never_refreshed_after_stale_window_blocks_and_alerts(tmp_path):
    async def fetch(url, timeout):
        raise OSError("no route")
    sink = Rec()
    rt = Runtime(news_app(tmp_path, stale_after_s=0.001, http_retries=0), env={}, feed_connect=ticks(),
                 news_fetch=fetch, alert_sinks=[sink])
    rep = run_order(rt)
    assert rep[0].status is ExecStatus.REJECTED and "stale" in rep[0].reason
    assert any("NEWS CALENDAR STALE" in a.title for a in sink.got)


def test_bad_news_file_refuses_startup(tmp_path):
    p = tmp_path / "ev.csv"
    p.write_text("time_utc,currency,impact,title\nbad,USD,high,x\n")
    with pytest.raises(StartupError, match="news"):
        Runtime(news_app(tmp_path, files=[str(p)]), env={}, alert_sinks=[LogAlertSink()])


def test_news_disabled(tmp_path):
    rt = mk_rt(tmp_path, app=mk_app(tmp_path, news={"enabled": False}))
    assert rt.calendar is None and rt.gate.blackout is None
    rt.journal.close()


def test_news_cli_offline_lists_file_events(tmp_path, capsys):
    from fluyt.__main__ import main
    from tests.test_runtime import write_cfg
    p = tmp_path / "ev.csv"
    d = datetime.fromtimestamp(time.time() + 3600, UTC).isoformat()
    p.write_text(f"time_utc,currency,impact,title\n{d},USD,high,US CPI\n")
    cfg = write_cfg(tmp_path, news={"files": [str(p)], "cache_file": None})
    assert main(["--config", str(cfg), "news", "--offline"]) == 0
    out = capsys.readouterr().out
    assert "OFF" in out and "US CPI" in out and "BTCUSD" in out
