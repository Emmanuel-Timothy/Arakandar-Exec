from __future__ import annotations

import asyncio
from decimal import Decimal as D

import pytest
import yaml

from fluyt.config import AppConfig
from fluyt.execution import ExecStatus, LogSink, OrderExecutor, PaperBroker
from fluyt.feeds import FeedManager
from fluyt.feeds.events import FeedEventKind as K
from fluyt.models import AssetClass, Order, OrderType, Side
from fluyt.risk import KillSwitch, RiskGate
from tests.feeds.conftest import (
    EXAMPLE,
    T0,
    Clock,
    Events,
    FakeConnect,
    FakeWs,
    Gate,
    app_config,
    bt,
)


def test_builds_one_binance_feed_with_fx_reference():
    m = FeedManager(app_config(), Gate(), connect=FakeConnect([]))
    assert list(m.feeds) == ["binance"]
    assert m.feeds["binance"].symbols == ["BTCUSDT", "ETHUSDT", "USDCUSDT"]


def test_unsupported_venue_rejected():
    r = yaml.safe_load(EXAMPLE.read_text())
    r["instruments"]["AAPL"] = {"venue": "ibkr", "venue_symbol": "AAPL", "base_asset": "AAPL", "quote_ccy": "USD"}
    with pytest.raises(ValueError, match="ibkr"):
        FeedManager(AppConfig.model_validate(r), Gate())


def test_watchdog_stale_and_recovered_transitions():
    clock, ev = Clock(), Events()
    m = FeedManager(app_config(stale_after_s=5), Gate(), ev, clock, connect=FakeConnect([]))
    m._started_at = T0
    m.check_stale()
    assert ev == []
    clock.t = T0 + 6
    m.check_stale()
    m.check_stale()
    stale = ev.kinds(K.SYMBOL_STALE)
    assert sorted(e.symbol for e in stale) == ["BTCUSD", "ETHUSD"] and stale[0].feed == "binance"
    assert "since start" in stale[0].detail and m.stale_symbols == {"BTCUSD", "ETHUSD"}
    m.book.on_quote("binance", "USDCUSDT", D(1), D(1), clock.t)
    m.book.on_quote("binance", "BTCUSDT", D(100), D(100), clock.t)
    m.book.on_quote("binance", "ETHUSDT", D(10), D(10), clock.t)
    m.check_stale()
    assert len(ev.kinds(K.SYMBOL_RECOVERED)) == 2 and m.stale_symbols == set()


def test_health_shape():
    clock = Clock()
    m = FeedManager(app_config(), Gate(), None, clock, connect=FakeConnect([]))
    h = m.health()["binance"]
    assert h.connected is False and h.last_msg_ts is None and h.symbols == {"BTCUSD": None, "ETHUSD": None}
    m.book.on_quote("binance", "USDCUSDT", D(1), D(1), T0)
    m.book.on_quote("binance", "BTCUSDT", D(100), D(100), T0)
    assert m.health()["binance"].symbols == {"BTCUSD": T0, "ETHUSD": None}


def test_end_to_end_feed_to_real_gate_and_executor(tmp_path):
    """Binance messages -> PriceBook (USDT->USD) -> RiskGate.update_price + executor mark -> paper fill."""
    clock, ev = Clock(), Events()
    app = app_config()
    app = app.model_copy(update={"risk": app.risk.model_copy(update={"kill_switch_file": None})})
    gate = RiskGate(app.risk, KillSwitch(None))
    conn = FakeConnect([FakeWs([bt("USDCUSDT", "1.0000", "1.0002"), bt("BTCUSDT", "49990", "50010")])])
    m = FeedManager(app, gate, ev, clock, connect=conn)
    sink = LogSink(tmp_path / "x.jsonl")
    ex = OrderExecutor(app.executor, gate, PaperBroker(m.book), m.book, KillSwitch(None), sink,
                       live=False, clock=clock)

    async def body():
        sink.start()
        m.start()
        runner = asyncio.create_task(ex.run())
        for _ in range(500):
            if m.book.latest("BTCUSD"):
                break
            await asyncio.sleep(0.001)
        q = m.book.latest("BTCUSD")
        assert q is not None and q.ts == T0
        assert q.price == D(50000) / D("1.0001")  # USDT slightly below USD
        assert gate._marks["BTCUSD"][0] == q.price
        o = Order("c1", "BTCUSD", AssetClass.CRYPTO, Side.BUY, D("0.05"), OrderType.MARKET, None,
                  "test", q.ts, clock())
        r = await ex.submit(o)
        assert r.status is ExecStatus.FILLED, r.reason
        assert gate.positions["BTCUSD"].qty == D("0.05")
        clock.t += 10  # feed goes quiet: executor/gate must refuse
        r2 = await ex.submit(Order("c2", "BTCUSD", AssetClass.CRYPTO, Side.BUY, D("0.01"),
                                   OrderType.MARKET, None, "test", q.ts, clock()))
        assert r2.status is ExecStatus.REJECTED and "stale" in r2.reason
        await ex.stop()
        await runner
        await m.stop()
        await sink.close()

    asyncio.run(body())
    assert K.CONNECTED in ev.kinds()


def test_stop_is_clean_and_idempotent_start():
    async def body():
        m = FeedManager(app_config(watchdog_interval_s=0.001), Gate(), connect=FakeConnect([]))
        m.start()
        m.start()
        assert len(m._tasks) == 2
        await asyncio.sleep(0.01)
        await m.stop()
        assert m._tasks == []

    asyncio.run(body())


def test_events_and_health_drive_monitoring():
    """Contract with fluyt.monitoring: feed events and health() raise/clear alerts."""
    from fluyt.monitoring import build_monitoring

    clock = Clock()
    app = app_config(stale_after_s=5)
    gate = RiskGate(app.risk, KillSwitch(None))
    holder: list = []
    m = FeedManager(app, gate, lambda ev: holder[0].on_feed_event(ev), clock, connect=FakeConnect([]))
    mon, _ = build_monitoring(app, gate, m.book, feed_health=m.health, sinks=[], clock=clock)
    holder.append(mon)
    m._started_at = T0
    clock.t = T0 + 16  # past the book's startup grace for a missing FX reference
    m.check_stale()
    m.book.on_quote("binance", "BTCUSDT", D(100), D(100), clock.t)  # no USDT rate yet
    mon.drain()
    mon.check_all()
    keys = set(mon.alerts.active_keys("feed"))
    assert {"feed:binance:BTCUSD:stale", "feed:fx:fx", "feed_watchdog:binance"} <= keys


def _fx_app():
    from fluyt.config import load_config as lc
    from pathlib import Path
    return lc(Path(__file__).resolve().parents[2] / "config" / "fluyt.fx.example.yaml", env={})


FX_ENV = {"OANDA_PRACTICE_API_TOKEN": "t", "OANDA_PRACTICE_ACCOUNT_ID": "101-1"}


def test_oanda_feed_built_and_needs_env():
    import pytest as _pt
    from fluyt.feeds.manager import FeedManager as FM
    app = _fx_app()
    fm = FM(app, None, env=FX_ENV)
    assert set(fm.feeds) == {"oanda"}
    assert fm.feeds["oanda"].symbols == ["AUD_JPY", "AUD_USD", "EUR_USD", "GBP_USD", "USD_JPY",
                                         "XAG_USD", "XAU_USD"]
    with _pt.raises(RuntimeError, match="OANDA_PRACTICE_API_TOKEN"):
        FM(app, None, env={})


def test_market_hours_pause_stale_then_reopen():
    from datetime import datetime
    from fluyt.feeds.manager import FeedManager as FM
    from fluyt.markets import NY
    ev, clock = Events(), Clock()
    clock.t = datetime(2026, 1, 3, 12, tzinfo=NY).timestamp()  # Saturday
    fm = FM(_fx_app(), None, on_event=ev, clock=clock, env=FX_ENV)
    fm.start = lambda: None  # type: ignore[method-assign]
    fm._started_at = clock.t - 3600
    fm.check_stale()
    assert len(ev.kinds(K.MARKET_CLOSED)) == 7 and not ev.kinds(K.SYMBOL_STALE)
    clock.t = datetime(2026, 1, 4, 17, 5, tzinfo=NY).timestamp()  # FX reopened, inside grace
    fm.check_stale()
    assert not ev.kinds(K.MARKET_OPEN)
    clock.t = datetime(2026, 1, 4, 17, 20, tzinfo=NY).timestamp()  # FX open, metals still closed
    fm.check_stale()
    fx = ["AUDJPY", "AUDUSD", "EURUSD", "GBPUSD", "USDJPY"]
    assert sorted(e.symbol for e in ev.kinds(K.MARKET_OPEN)) == fx
    assert sorted(e.symbol for e in ev.kinds(K.SYMBOL_STALE)) == fx
