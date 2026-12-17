from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from fluyt.execution import Quote
from fluyt.models import AssetClass, Order, OrderType, Position, Side
from fluyt.monitoring import AlertingLogSink, AlertManager, Monitor, Severity
from fluyt.monitoring.monitor import FLATTEN_STRATEGY
from fluyt.risk import KillSwitch
from fluyt.risk.gate import FLATTEN_STRATEGY as GATE_FLATTEN
from tests.monitoring.helpers import Clock, RecSink, fast_cfg, flush


class Gate:
    def __init__(self) -> None:
        self.positions: dict[str, Position] = {}
        self.daily_loss_hit = False
        self.pnl = Decimal(0)

    def daily_pnl(self) -> Decimal:
        return self.pnl


class Prices:
    def __init__(self) -> None:
        self.q: dict[str, Quote] = {}

    def latest(self, symbol: str) -> Quote | None:
        return self.q.get(symbol)


@dataclass
class FeedEvent:
    ts: float
    feed: str
    kind: str
    symbol: str | None = None
    detail: str = ""


class H:
    def __init__(self, **cfg) -> None:
        self.clock, self.gate, self.prices, self.kill = Clock(), Gate(), Prices(), KillSwitch()
        self.health: dict[str, dict] = {}
        self.sink = RecSink()
        self.cfg = fast_cfg(**cfg)
        self.alerts = AlertManager(self.cfg, [self.sink], clock=self.clock)
        self.mon = Monitor(self.cfg, self.alerts, kill_switch=self.kill, gate=self.gate,
                           prices=self.prices, feed_health=lambda: self.health,
                           max_daily_loss=Decimal(1000), flatten_on_daily_loss=True, clock=self.clock)

    async def step(self) -> list[str]:
        """Process queued events + one poll, deliver, return titles delivered so far."""
        self.mon.drain()
        self.mon.check_all()
        await flush(self.alerts)
        return self.sink.titles()


def run(fn):
    async def body():
        h = H()
        h.alerts.start()
        try:
            await fn(h)
        finally:
            await h.alerts.close()
    asyncio.run(body())


def order(strategy="s", cid="o1", symbol="XAUUSD") -> Order:
    return Order(cid, symbol, AssetClass.COMMODITY, Side.SELL, Decimal("2"), OrderType.MARKET,
                 None, strategy, 0.0, 0.0)


def test_flatten_strategy_constant_matches_gate():
    assert FLATTEN_STRATEGY == GATE_FLATTEN


def test_kill_switch_event_and_poll_dedupe_then_resolve():
    async def t(h: H):
        h.kill.trip("manual")
        h.mon.on_executor_event("kill_switch", {"reason": "manual"})
        titles = await h.step()
        assert titles == ["KILL SWITCH TRIPPED: all trading halted"]
        assert h.sink.got[0].severity is Severity.CRITICAL and "manual" in h.sink.got[0].detail
        h.kill.reset()
        assert (await h.step())[-1] == "RESOLVED: KILL SWITCH TRIPPED: all trading halted"
    run(t)


def test_unknown_broker_state_alert():
    async def t(h: H):
        h.mon.on_executor_event("order_unknown", {"order": order(), "reason": "timeout"})
        await h.step()
        a = h.sink.got[0]
        assert a.severity is Severity.CRITICAL and a.title == "Unknown broker state after timeout"
        assert a.data["order"] == "o1"
    run(t)


def test_failed_flatten_alerts_normal_reject_does_not():
    async def t(h: H):
        h.mon.on_executor_event("order_rejected", {"order": order(), "reason": "risk: limit"})
        h.mon.on_executor_event("order_failed", {"order": order(FLATTEN_STRATEGY, "f1"),
                                                 "status": "REJECTED", "reason": "broker rejected"})
        titles = await h.step()
        assert titles == ["Flatten FAILED for XAUUSD: position still open"]
        assert "does NOT retry" in h.sink.got[0].detail
    run(t)


def test_flatten_unknown_gets_both_alerts():
    async def t(h: H):
        h.mon.on_executor_event("order_unknown", {"order": order(FLATTEN_STRATEGY, "f2"),
                                                  "reason": "timeout"})
        titles = await h.step()
        assert titles == ["Flatten FAILED for XAUUSD: position still open",
                          "Unknown broker state after timeout"]
    run(t)


def test_other_executor_events():
    async def t(h: H):
        for ev, d in [("cancel_all_failed", {"error": "x"}), ("flatten_error", {"error": "y"}),
                      ("fill_mismatch", {"order": order(), "fill": None}),
                      ("order_failed", {"order": order(cid="a"), "status": "FAILED", "reason": "r"}),
                      ("order_failed", {"order": order(cid="b"), "status": "FAILED", "reason": "r"}),
                      ("order_queued", {"order": order()}), ("order_filled", {"order": order()})]:
            h.mon.on_executor_event(ev, d)
        await h.step()
        assert h.sink.keys() == ["cancel_all_failed", "flatten_error", "fill_mismatch:o1",
                                 "broker_unavailable"]  # second broker failure in cooldown
    run(t)


def test_daily_loss_limit():
    async def t(h: H):
        h.gate.daily_loss_hit, h.gate.pnl = True, Decimal("-1200")
        await h.step()
        await h.step()
        a = h.sink.got
        assert len(a) == 1 and a[0].title == "DAILY LOSS LIMIT HIT: new orders stopped"
        assert "-1200" in a[0].detail and "-1000" in a[0].detail and "Flattening" in a[0].detail
        h.gate.daily_loss_hit = False
        assert (await h.step())[-1].startswith("RESOLVED: DAILY LOSS")
    run(t)


def test_stale_price_on_held_position():
    async def t(h: H):
        h.gate.positions["XAUUSD"] = Position("XAUUSD", AssetClass.COMMODITY, Decimal("2"), Decimal(1))
        h.gate.positions["AAPL"] = Position("AAPL", AssetClass.STOCK, Decimal(0))  # flat: ignored
        h.prices.q["XAUUSD"] = Quote(Decimal(1), h.clock() - 5)
        assert await h.step() == []
        h.clock.t += 60
        assert await h.step() == ["Stale price on HELD position XAUUSD"]
        del h.gate.positions["XAUUSD"]  # closed -> resolved
        assert (await h.step())[-1] == "RESOLVED: Stale price on HELD position XAUUSD"
        h.gate.positions["BTCUSD"] = Position("BTCUSD", AssetClass.CRYPTO, Decimal(1), Decimal(1))
        await h.step()
        assert "no price at all" in h.sink.got[-1].detail
    run(t)


def test_feed_events_sequence():
    async def t(h: H):
        T = h.clock()
        for k in ("feed_silent", "disconnected", "reconnecting"):
            h.mon.on_feed_event(FeedEvent(T, "binance", k, None, "no msgs 30s"))
        h.mon.on_feed_event(FeedEvent(T, "binance", "symbol_stale", "BTCUSD", "10s"))
        h.mon.on_feed_event(FeedEvent(T, "fx", "fx_unavailable", None, "EURUSD"))
        await h.step()
        assert h.sink.keys() == ["feed:binance:silent", "feed:binance:conn",
                                 "feed:binance:BTCUSD:stale", "feed:fx:fx"]
        assert h.sink.got[0].severity is Severity.CRITICAL
        h.mon.on_feed_event(FeedEvent(T, "binance", "connected"))
        h.mon.on_feed_event(FeedEvent(T, "binance", "symbol_recovered", "BTCUSD"))
        h.mon.on_feed_event(FeedEvent(T, "fx", "fx_recovered"))
        await h.step()
        assert [a.resolved for a in h.sink.got[4:]] == [True] * 4
        h.mon.on_feed_event(FeedEvent(T, "binance", "error", None, "bad json"))
        h.mon.on_feed_event(FeedEvent(T, "binance", "error", None, "bad json"))
        await h.step()
        assert h.sink.keys()[-1] == "feed:binance:error" and len(h.sink.got) == 9
    run(t)


def test_feed_watchdog_from_health():
    async def t(h: H):
        h.health = {"binance": {"last_msg_ts": h.clock() - 1, "connected": True},
                    "oanda": {"last_msg_ts": None, "connected": False}}
        assert await h.step() == ["Feed oanda has gone quiet"]
        h.clock.t += 30
        assert (await h.step())[-1] == "Feed binance has gone quiet"
        h.health["binance"]["last_msg_ts"] = h.clock()
        assert (await h.step())[-1] == "RESOLVED: Feed binance has gone quiet"
    run(t)


def test_feed_watchdog_startup_grace():
    async def t(h: H):
        h.mon._started_at = h.clock()  # as Monitor.start() sets it
        h.health = {"binance": {"last_msg_ts": None, "connected": False}}
        assert await h.step() == []  # just started: no message yet is not an outage
        h.clock.t += h.cfg.feed_stale_s + 1
        assert await h.step() == ["Feed binance has gone quiet"]
    run(t)


def test_broken_check_and_drops_are_reported_not_raised():
    async def t(h: H):
        def boom():
            raise RuntimeError("health down")
        h.mon._feed_health = boom
        for _ in range(h.cfg.event_queue_maxsize + 3):
            h.mon.on_executor_event("order_queued", {})
        await h.step()
        assert set(h.sink.keys()) == {"monitor_error:feed_watchdog", "monitor_drops"}
    run(t)


def test_background_tasks_run_and_close(tmp_path: Path):
    async def body():
        h = H()
        h.mon.start()
        h.kill.trip("x")
        await asyncio.sleep(0.05)
        await h.mon.close()
        assert h.sink.titles() == ["KILL SWITCH TRIPPED: all trading halted"]
    asyncio.run(body())


def test_tap_forwards_and_never_raises(tmp_path: Path):
    async def body():
        seen = []

        def handler(ev, data):
            seen.append(ev)
            raise RuntimeError("monitor bug")

        sink = AlertingLogSink(tmp_path / "x.jsonl", handler)
        sink.start()
        sink.emit("kill_switch", reason="r")  # must not raise
        await sink.close()
        assert seen == ["kill_switch"] and sink.tap_errors == 1
        assert json.loads((tmp_path / "x.jsonl").read_text())["event"] == "kill_switch"
    asyncio.run(body())


def test_market_closed_pauses_held_position_price_alert():
    async def t(h: H):
        is_open = {"v": True}
        h.mon._market_open = lambda sym, ts: is_open["v"]
        h.gate.positions["EURUSD"] = Position("EURUSD", AssetClass.FX, Decimal("1000"), Decimal(1))
        h.prices.q["EURUSD"] = Quote(Decimal(1), h.clock() - 120)
        assert await h.step() == ["Stale price on HELD position EURUSD"]
        is_open["v"] = False  # weekend: resolved, one info note about gap risk
        titles = await h.step()
        assert titles[-2:] == ["RESOLVED: Stale price on HELD position EURUSD",
                               "Holding EURUSD while its market is closed"]
        h.clock.t += 3600
        assert len(await h.step()) == 3  # no repeats while closed
        is_open["v"] = True
        assert (await h.step())[-1] == "Stale price on HELD position EURUSD"
    run(t)


def test_market_closed_event_clears_stale_alert():
    async def t(h: H):
        T = h.clock()
        h.mon.on_feed_event(FeedEvent(T, "oanda", "symbol_stale", "EURUSD", "20s"))
        h.mon.on_feed_event(FeedEvent(T, "oanda", "market_closed", "EURUSD", "fx session closed"))
        await h.step()
        assert h.sink.titles() == ["Stale data: EURUSD on oanda", "RESOLVED: Stale data: EURUSD on oanda",
                                   "Market closed: EURUSD"]
    run(t)


def test_entry_guard_alerts_fire_and_resolve():
    async def fn(h):
        assert not any("REDUCE-ONLY" in t or "STREAK" in t for t in await h.step())  # fake gate lacks them
        h.gate.reduce_only_reason = None
        h.gate.pause_reason = lambda now: None
        assert not any("REDUCE-ONLY" in t for t in await h.step())
        h.gate.reduce_only_reason = "reduce-only file x"
        h.gate.pause_reason = lambda now: "3 losing trades in a row"
        titles = await h.step()
        assert any("REDUCE-ONLY" in t for t in titles) and any("LOSING STREAK" in t for t in titles)
        h.gate.reduce_only_reason = None
        h.gate.pause_reason = lambda now: None
        titles = await h.step()
        assert "RESOLVED: REDUCE-ONLY: new entries blocked" in titles
        assert "RESOLVED: LOSING STREAK: new entries paused" in titles
    run(fn)


def test_leverage_and_margin_alerts_fire_and_resolve():
    from decimal import Decimal as Dm
    st = {"leverage": Dm("0.5"), "max": Dm("1.5"), "equity": Dm(10_000), "margin_level_pct": Dm(6000),
          "stop_out_level_pct": Dm(50), "account_age_s": 5.0, "account_fresh": True,
          "require_broker_equity": True, "margin_alert_level_pct": Dm(500)}

    async def fn(h):
        h.gate.leverage_status = lambda now: dict(st)
        assert not any("LEVERAGE" in t or "MARGIN" in t or "EQUITY" in t for t in await h.step())
        st.update(leverage=Dm("1.8"), margin_level_pct=Dm(300), account_fresh=False)
        titles = await h.step()
        assert any("EFFECTIVE LEVERAGE ABOVE CAP" in t for t in titles)
        assert any("NO FRESH BROKER EQUITY" in t for t in titles)
        assert not any("MARGIN LEVEL LOW" in t for t in titles)  # stale level is not trusted
        st.update(account_fresh=True)
        titles = await h.step()
        assert any("BROKER MARGIN LEVEL LOW" in t for t in titles)
        st.update(leverage=Dm("0.5"), margin_level_pct=Dm(6000))
        titles = await h.step()
        assert "RESOLVED: EFFECTIVE LEVERAGE ABOVE CAP: new entries blocked" in titles
        assert "RESOLVED: BROKER MARGIN LEVEL LOW: close to stop-out" in titles
        assert "RESOLVED: NO FRESH BROKER EQUITY: new entries blocked" in titles
    run(fn)
