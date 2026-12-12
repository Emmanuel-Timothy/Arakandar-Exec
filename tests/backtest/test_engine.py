from __future__ import annotations

import functools
import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from fluyt.backtest.__main__ import main
from fluyt.backtest.data import KlineCache, parse_kline
from fluyt.backtest.engine import run_backtest, run_backtest_in_process
from fluyt.backtest.metrics import max_drawdown, sharpe
from fluyt.execution.executor import ExecStatus
from fluyt.models import Side
from tests.fixtures.config import T0, app_config, bars
from tests.fixtures.strategies import Boom, BuyAndHold, ScriptedStrategy

D = Decimal


def scripted(script: dict, symbols: tuple[str, ...] = ("BTCUSD",)) -> functools.partial:
    return functools.partial(ScriptedStrategy, script, symbols)


async def test_round_trip_pnl_matches_hand_calc() -> None:
    app = app_config(backtest={"fee_bps": 10, "slippage_bps": 10})
    data = {"BTCUSD": bars("BTCUSD", ["100", "110", "120", "130"])}
    holder: list[ScriptedStrategy] = []

    def make() -> ScriptedStrategy:
        s = ScriptedStrategy({0: (Side.BUY, "1"), 2: (Side.SELL, "1")})
        holder.append(s)
        return s

    res = await run_backtest(app, make, data)
    m = res.metrics
    # buy at bar1 open 100 (+10bp), sell at bar3 open 120 (-10bp), 10bp fees each
    buy, sell = D("100.1"), D("119.88")
    expect = sell - buy - buy * D("0.001") - sell * D("0.001")
    assert m.pnl == expect and m.end_equity == D(100_000) + expect
    assert (m.orders, m.fills, m.rejected, m.closed_trades, m.win_rate) == (2, 2, 0, 1, 1.0)
    assert m.fees == buy * D("0.001") + sell * D("0.001") and m.turnover == buy + sell
    assert [f.price for f in res.fills] == [buy, sell]
    # the strategy saw the risk gate's positions and got its fills
    s = holder[0]
    assert [v.position("BTCUSD") for v in s.views] == [0, 1, 1, 0]
    assert [f.side for f in s.fills] == [Side.BUY, Side.SELL]
    assert len(res.equity) == 4 and res.halted is None


async def test_orders_go_through_the_real_risk_gate() -> None:
    app = app_config(risk={"max_order_notional": 500})
    data = {"BTCUSD": bars("BTCUSD", ["100", "100", "100"])}
    res = await run_backtest(app, scripted({0: (Side.BUY, "10"), 1: (Side.BUY, "1")}), data)
    assert [r.status for r in res.reports] == [ExecStatus.REJECTED, ExecStatus.FILLED]
    assert res.metrics.rejects_by_reason == {"risk:max_order_notional": 1}
    assert res.metrics.fills == 1


async def test_broker_rejects_are_reported_and_release_reservation() -> None:
    app = app_config(risk={"max_position_notional_per_asset": {c: 150 for c in ("stock", "fx", "crypto", "commodity")},
                           "symbols": {"BTCUSD": {"asset_class": "crypto", "allow_short": True},
                                       "ETHUSD": {"asset_class": "crypto"}}})
    data = {"BTCUSD": bars("BTCUSD", ["100", "100", "100", "100"])}
    # sell with nothing held (spot; gate told shorts are fine) -> broker reject; then a buy must still fit the asset limit
    res = await run_backtest(app, scripted({0: (Side.SELL, "1"), 1: (Side.BUY, "1")}), data)
    assert [r.status for r in res.reports] == [ExecStatus.REJECTED, ExecStatus.FILLED]
    assert list(res.metrics.rejects_by_reason) == ["broker:insufficient BTCUSD balance"]


async def test_daily_loss_limit_halts_flattens_and_resets_next_day() -> None:
    app = app_config(risk={"max_daily_loss": 30, "flatten_on_daily_loss": True})
    # 24 hourly bars per day: buy 1 at bar 0, crash at bar 3 (-40), more buys rejected, day 2 ok
    closes = ["100"] * 3 + ["60"] * 45
    data = {"BTCUSD": bars("BTCUSD", closes)}
    res = await run_backtest(app, scripted({0: (Side.BUY, "1"), 5: (Side.BUY, "1"), 30: (Side.BUY, "1")}), data)
    st = [(r.order.strategy_id, r.order.side, r.status) for r in res.reports]
    assert st == [
        ("script", Side.BUY, ExecStatus.FILLED),
        ("risk_flatten", Side.SELL, ExecStatus.FILLED),
        ("script", Side.BUY, ExecStatus.REJECTED),  # halted for the rest of day 1
        ("script", Side.BUY, ExecStatus.FILLED),  # day 2: reset_day lifted the halt
    ]
    assert res.daily_loss_halts == 1
    assert res.metrics.rejects_by_reason == {"risk:daily_loss_limit": 1}


async def test_daily_loss_without_flatten_keeps_position() -> None:
    app = app_config(risk={"max_daily_loss": 30, "flatten_on_daily_loss": False})
    data = {"BTCUSD": bars("BTCUSD", ["100", "100", "60", "60"])}
    res = await run_backtest(app, scripted({0: (Side.BUY, "1")}), data)
    assert len(res.fills) == 1 and res.daily_loss_halts == 1


async def test_multi_symbol_bars_are_time_ordered() -> None:
    app = app_config()
    seen: list[tuple[float, str]] = []

    class Rec(ScriptedStrategy):
        def on_bar(self, bar, view):  # type: ignore[no-untyped-def]
            seen.append((bar.end_ts, bar.symbol))
            return []

    data = {"BTCUSD": bars("BTCUSD", ["1", "2"]), "ETHUSD": bars("ETHUSD", ["3", "4", "5"], step=1800)}
    await run_backtest(app, lambda: Rec({}, ("BTCUSD", "ETHUSD")), data)
    assert seen == sorted(seen) and len(seen) == 5


async def test_strategy_error_ends_run_without_orders() -> None:
    res = await run_backtest(app_config(), Boom, {"BTCUSD": bars("BTCUSD", ["1", "2"])})
    assert res.halted and "boom" in res.halted and res.metrics.orders == 0


async def test_missing_symbol_data_is_an_error() -> None:
    with pytest.raises(ValueError, match="no bars"):
        await run_backtest(app_config(), BuyAndHold, {"ETHUSD": bars("ETHUSD", ["1"])})


async def test_in_process_matches_inline() -> None:
    app = app_config(backtest={"fee_bps": 10})
    data = {"BTCUSD": bars("BTCUSD", ["100", "105", "95", "120"])}
    a = await run_backtest(app, BuyAndHold, data)
    b = await run_backtest_in_process(app, BuyAndHold, data)
    assert a.metrics == b.metrics and b.metrics.fills == 1


def test_metrics() -> None:
    assert max_drawdown([100, 120, 90, 130, 117]) == (25.0, 30.0)
    assert max_drawdown([1, 2, 3]) == (0.0, 0.0)
    assert sharpe([100, 100], 365) is None
    assert sharpe([100, 100, 100, 100], 365) is None
    s = sharpe([100, 101, 100.5, 102], 365)
    assert s is not None and s > 0


def test_cli_run_writes_report(tmp_path: Path) -> None:
    data_dir = tmp_path / "klines"
    app = app_config(backtest={"data_dir": str(data_dir)})
    cfg = json.loads(app.model_dump_json())
    cfg_path = tmp_path / "fluyt.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg))
    c = KlineCache(data_dir)
    for d in (date(2026, 1, 1), date(2026, 1, 2)):
        rows = [parse_kline([int((b.start_ts) * 1000), str(b.open), str(b.high), str(b.low), str(b.close), "10"])
                for b in bars("BTCUSD", [str(100 + i) for i in range(24)],
                              t0=T0 + (d.day - 1) * 86400)]
        c.write_day("binance", "BTCUSDT", "1h", d, rows)
    out = tmp_path / "out"
    rc = main(["--config", str(cfg_path), "run", "--strategy", "tests.fixtures.strategies:BuyAndHold",
               "--symbols", "BTCUSD", "--start", "2026-01-01", "--end", "2026-01-02", "--out", str(out)])
    assert rc == 0
    m = json.loads((out / "metrics.json").read_text())
    assert m["fills"] == 1 and m["days"] == 2 and m["halted"] is None
    assert len((out / "equity.csv").read_text().splitlines()) == 49
    assert len((out / "fills.csv").read_text().splitlines()) == 2


async def test_news_files_blackout_entries_in_backtest(tmp_path: Path) -> None:
    from datetime import datetime, timezone
    p = tmp_path / "ev.csv"
    when = datetime.fromtimestamp(T0 + 3600, timezone.utc).isoformat()
    p.write_text(f"time_utc,currency,impact,title\n{when},USD,high,US CPI\n")
    app = app_config(news={"enabled": True, "sources": [], "files": [str(p)], "cache_file": None})
    data = {"BTCUSD": bars("BTCUSD", ["100"] * 5)}
    res = await run_backtest(app, scripted({0: (Side.BUY, "1"), 3: (Side.BUY, "1")}), data)
    assert [r.status for r in res.reports] == [ExecStatus.REJECTED, ExecStatus.FILLED]
    assert res.metrics.rejects_by_reason == {"risk:news_blackout": 1}
