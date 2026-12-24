"""`strategies:` config, live warm-up and StrategySet wiring (runner -> executor.submit only)."""
from __future__ import annotations

import asyncio
from decimal import Decimal
from typing import Any

import pytest

from fluyt.backtest.data import Kline
from fluyt.execution.executor import ExecStatus, ExecutionReport
from fluyt.models import Order
from fluyt.strategy.config import StrategyConfig
from fluyt.strategy.live import StrategySet, check_warmup_venue, fetch_warmup, fetch_warmup_mt5
from tests.fixtures.config import T0, app_config, bars

D = Decimal
MAC = "fluyt.strategies:MACrossover"


def scfg(**kw: Any) -> dict[str, Any]:
    return {"spec": MAC, "params": {"fast": 2, "slow": 3}, "host_mode": "inline", **kw}


# ---- config ---------------------------------------------------------------------------------
def test_config_factory_validates() -> None:
    f = StrategyConfig(**scfg()).factory()
    assert f().slow_n == 3
    with pytest.raises(ValueError, match="No module"):
        StrategyConfig(spec="nope.mod:X").factory()
    with pytest.raises(ValueError, match="not a Strategy"):
        StrategyConfig(spec="fluyt.models:Order").factory()
    with pytest.raises(ValueError, match="params"):
        StrategyConfig(spec=MAC, params={"fast": 9, "slow": 3}).factory()
    with pytest.raises(ValueError, match="params"):
        StrategyConfig(spec=MAC, params={"bogus": 1}).factory()
    with pytest.raises(ValueError):
        StrategyConfig(spec=MAC, interval="7m")
    with pytest.raises(ValueError):
        StrategyConfig(spec="no colon")
    assert StrategyConfig(spec=MAC).enabled is False  # never on by default


def test_app_config_checks_symbol() -> None:
    with pytest.raises(ValueError, match="not in instruments"):
        app_config(strategies={"x": scfg(params={"symbol": "DOGEUSD"})})
    assert "x" in app_config(strategies={"x": scfg()}).strategies


def test_warmup_venue_must_match_feed() -> None:
    app = app_config()  # feeds default: testnet websocket
    check_warmup_venue(app, "x", StrategyConfig(**scfg()))  # no warm-up: nothing to check
    with pytest.raises(ValueError, match="needs warmup_url"):
        check_warmup_venue(app, "x", StrategyConfig(**scfg(warmup_bars=5)))
    with pytest.raises(ValueError, match="different networks"):
        check_warmup_venue(app, "x", StrategyConfig(**scfg(warmup_bars=5,
                                                           warmup_url="https://data-api.binance.vision")))
    check_warmup_venue(app, "x", StrategyConfig(**scfg(warmup_bars=5,
                                                       warmup_url="https://testnet.binance.vision")))


# ---- warm-up fetch --------------------------------------------------------------------------
class FakeKlines:
    def __init__(self, fail: bool = False) -> None:
        self.calls: list[tuple[str, str, int, int]] = []
        self.fail = fail

    async def fetch(self, venue_symbol: str, interval: str, start_ms: int, end_ms: int) -> list[Kline]:
        self.calls.append((venue_symbol, interval, start_ms, end_ms))
        if self.fail:
            raise RuntimeError("network down")
        step = 3_600_000
        return [Kline(t, D(100), D(110), D(90), D(105), D(1)) for t in range(start_ms, end_ms, step)]


async def test_fetch_warmup_completed_bars_in_base_currency() -> None:
    app = app_config()
    cfg = StrategyConfig(**scfg(warmup_bars=3, warmup_url="https://testnet.binance.vision"))
    rates = iter([None, None, D("0.5")])
    kc = FakeKlines()
    now = T0 + 10 * 3600 + 1234  # 1234s into the forming bar
    out = await fetch_warmup(app, cfg, ("BTCUSD",), lambda c: next(rates), now, kc,  # type: ignore[arg-type]
                             sleep=lambda s: asyncio.sleep(0))
    end = int((T0 + 10 * 3600) * 1000)
    assert kc.calls == [("BTCUSDT", "1h", end - 3 * 3_600_000, end)]
    assert len(out) == 3 and out[-1].end_ts == T0 + 10 * 3600  # never the bar still forming
    assert out[0].close == D("52.5") and out[0].symbol == "BTCUSD"


async def test_fetch_warmup_refuses_without_fx() -> None:
    cfg = StrategyConfig(**scfg(warmup_bars=3, warmup_url="https://testnet.binance.vision"))
    with pytest.raises(ValueError, match="rate"):
        await fetch_warmup(app_config(), cfg, ("BTCUSD",), lambda c: None, T0, FakeKlines(),  # type: ignore[arg-type]
                           fx_wait_s=1, sleep=lambda s: asyncio.sleep(0))


# ---- StrategySet ----------------------------------------------------------------------------
class FakeExec:
    def __init__(self) -> None:
        self.orders: list[Order] = []

    def submit(self, order: Order) -> asyncio.Future[ExecutionReport]:
        self.orders.append(order)
        f: asyncio.Future[ExecutionReport] = asyncio.get_running_loop().create_future()
        f.set_result(ExecutionReport(order, ExecStatus.REJECTED, "test"))
        return f


class FakeTicks:
    def subscribe(self, maxsize: int | None = None) -> asyncio.Queue[Any]:
        return asyncio.Queue()

    def unsubscribe(self, q: Any) -> None:
        pass


class FakePositions:
    positions: dict[str, Any] = {}


class Sink:
    def __init__(self) -> None:
        self.events: list[tuple[str, dict[str, Any]]] = []

    def emit(self, event: str, **data: Any) -> None:
        self.events.append((event, data))


def mk_set(kc: FakeKlines, **cfg: Any) -> tuple[StrategySet, FakeExec, Sink]:
    app = app_config(strategies={
        "on": scfg(**{"enabled": True, "warmup_bars": 4, "warmup_url": "https://testnet.binance.vision",
                      **cfg}),
        "off": scfg(),
    })
    ex, sink = FakeExec(), Sink()
    return (StrategySet(app, ex, FakeTicks(), FakePositions(), sink, lambda c: D(1),
                        kline_client=kc, clock=lambda: T0 + 4 * 3600 + 5), ex, sink)  # type: ignore[arg-type]


async def test_strategy_set_warms_up_and_submits_via_executor_only() -> None:
    kc = FakeKlines()
    ss, ex, sink = mk_set(kc)
    assert [s.name for s in ss.items] == ["on"]  # disabled entries never start
    tasks = await ss.start()
    try:
        s = ss.items[0]
        assert len(s.host._inline._slow._w) == 3  # type: ignore[union-attr]  # primed by warm-up
        assert [e for e, _ in sink.events] == ["strategy_started"]
        # warm-up bars were all 105: a jump to 200 crosses fast above slow -> one BUY, via submit()
        [b] = bars("BTCUSD", ["200"], t0=T0 + 4 * 3600)
        assert s.runner is not None
        await s.runner.handle_bar(b)
        [o] = ex.orders
        assert o.side.value == "buy" and o.strategy_id == "mac" and o.tick_ts == b.end_ts
        assert o.client_order_id.startswith(f"mac-{sink.events[0][1]['run_id']}-")
        assert len(tasks) == 1 and not tasks[0].done()
    finally:
        await ss.close()
    assert tasks[0].done()


async def test_two_starts_never_reuse_order_ids() -> None:
    ids = []
    for _ in range(2):
        ss, _, sink = mk_set(FakeKlines())
        await ss.start()
        ids.append(sink.events[0][1]["run_id"])
        await ss.close()
    assert ids[0] != ids[1]


async def test_warmup_failure_alerts_and_still_starts() -> None:
    ss, _, sink = mk_set(FakeKlines(fail=True))
    await ss.start()
    try:
        assert [e for e, _ in sink.events] == ["strategy_warmup_failed", "strategy_started"]
        assert len(ss.items[0].host._inline._slow._w) == 0  # type: ignore[union-attr]
    finally:
        await ss.close()


async def test_stopped_strategy_is_reported() -> None:
    ss, _, sink = mk_set(FakeKlines(), spec="tests.fixtures.strategies:Boom", params={},
                         max_consecutive_errors=1, warmup_bars=0)
    [t] = await ss.start()
    s = ss.items[0]
    assert s.runner is not None
    await s.runner.handle_bar(bars("BTCUSD", ["1"])[0])
    await asyncio.wait_for(t, 2)
    reason = ss.stopped(t)
    assert "boom" in reason and sink.events[-1][0] == "strategy_stopped"
    await ss.close()


def test_bad_strategy_refused_at_build() -> None:
    app = app_config(strategies={"x": scfg(enabled=True, params={"fast": 5, "slow": 2})})
    with pytest.raises(ValueError, match="params"):
        StrategySet(app, FakeExec(), FakeTicks(), FakePositions(), Sink(), lambda c: D(1))  # type: ignore[arg-type]


# ---- MetaTrader 5 warm-up -------------------------------------------------------------------
class FakeHistory:
    def __init__(self, rates: Any) -> None:
        self.rates, self.calls = rates, []  # type: ignore[var-annotated]

    async def run(self, fn: Any, timeout: float) -> Any:
        return fn(self)

    def copy_rates_from_pos(self, *a: Any) -> Any:
        self.calls.append(a)
        return self.rates


def mt5_warm_app(**cfg: Any) -> Any:
    ins = {s: {"venue": "mt5", "venue_symbol": s, "base_asset": s[:3], "quote_ccy": s[3:], "hours": "fx"} for s in ("EURUSD", "GBPUSD", "EURGBP")}
    return app_config(risk={"symbols": {s: {"asset_class": "fx"} for s in ins}}, instruments=ins, feeds={"fx": {"GBP": {"fixed_rate": 1.3}}},
                      strategies={"r": {"spec": "fluyt.strategies:RangeCombo", "params": {"legs": ["EURUSD", "GBPUSD"], "window": 5}, "enabled": True,
                                        "host_mode": "inline", "warmup_bars": 10, "warmup_interval": "1d", **cfg}})


async def test_mt5_warmup_completed_weekday_bars_only() -> None:
    day = 86400
    # server dates: T0 = Thu 2026-01-01; Fri, Sat (dropped), Mon, Tue (still forming)
    h = FakeHistory([{"time": T0 + i * day, "open": 1.1, "high": 1.2, "low": 1.0, "close": round(1.1 + i / 100, 5)} for i in (0, 1, 2, 4, 5)])
    app = mt5_warm_app()
    now = T0 + 5 * day + 3600
    out = await fetch_warmup_mt5(app, app.strategies["r"], ("EURUSD", "GBPUSD"), now, h)  # type: ignore[arg-type]
    assert [float(b.close) for b in out if b.symbol == "EURUSD"] == [1.1, 1.11, 1.14] and len(out) == 6
    assert all(b.end_ts <= now for b in out) and h.calls[0] == ("EURUSD", 16408, 0, 11)
    with pytest.raises(ValueError, match="quoted in USD"):
        await fetch_warmup_mt5(app, app.strategies["r"], ("EURGBP",), now, h)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="no 1d history"):
        await fetch_warmup_mt5(app, app.strategies["r"], ("EURUSD",), now, FakeHistory(None))  # type: ignore[arg-type]


async def test_strategy_set_primes_range_strategy_from_mt5() -> None:
    h, sink = FakeHistory([{"time": T0 - i * 86400, "open": 1.1, "high": 1.2, "low": 1.0, "close": 1.1} for i in range(12, 1, -1)]), Sink()
    ss = StrategySet(mt5_warm_app(), FakeExec(), FakeTicks(), FakePositions(), sink, lambda c: D(1), mt5=h, clock=lambda: T0)  # type: ignore[arg-type]
    await ss.start()
    try:
        assert [e for e, _ in sink.events] == ["strategy_started"]
        assert len(ss.items[0].host._inline._closes) == 6  # type: ignore[union-attr]  # window + 1
    finally:
        await ss.close()


def test_leg_must_be_an_instrument() -> None:
    with pytest.raises(ValueError, match="leg 'XXXUSD'"):
        mt5_warm_app(params={"legs": ["EURUSD", "XXXUSD"]})
