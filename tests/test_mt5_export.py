"""research/metals/mt5_export.py against an in-memory fake MetaTrader5 module."""
from __future__ import annotations

import csv
import importlib.util
import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

_SPEC = importlib.util.spec_from_file_location(
    "mt5_export", Path(__file__).parents[1] / "research" / "metals" / "mt5_export.py")
assert _SPEC and _SPEC.loader
mx = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(mx)

ENV = {"MT5_DEMO_LOGIN": "123", "MT5_DEMO_PASSWORD": "pw", "MT5_DEMO_SERVER": "Demo-1"}
JAN = int(datetime(2024, 1, 10, 2, 0, tzinfo=UTC).timestamp())  # server time = UTC+2 in winter


class FakeMt5:
    TIMEFRAME_H1, TIMEFRAME_D1 = 16385, 16408

    def __init__(self, trade_mode: int = 0, tick_time: int | None = None) -> None:
        self.trade_mode, self.tick_time = trade_mode, tick_time
        self.shut = False
        self.calls: list[tuple] = []

    def initialize(self, **kw): self.kw = kw; return True
    def shutdown(self): self.shut = True
    def last_error(self): return (1, "ok")
    def account_info(self): return SimpleNamespace(trade_mode=self.trade_mode, currency="USD", margin_mode=0, leverage=100)
    def symbol_info(self, name):
        if name != "GOLD":
            return None
        return SimpleNamespace(name="GOLD", point=0.01, digits=2, trade_contract_size=100.0, swap_long=-50.0,
                               swap_short=10.0, swap_mode=1, spread=25)
    def symbols_get(self, pattern): return [SimpleNamespace(name="GOLD.x"), SimpleNamespace(name="GOLD")] if "XAU" in pattern else []
    def symbol_select(self, name, on): return True
    def symbol_info_tick(self, name): return None if self.tick_time is None else SimpleNamespace(time=self.tick_time)
    def copy_rates_range(self, sym, tf, start, end):
        self.calls.append((sym, tf, start, end))
        rows = [{"time": JAN + i * 3600, "open": 2000 + i, "high": 2001 + i, "low": 1999 + i, "close": 2000.5 + i,
                 "tick_volume": 10, "spread": 30} for i in range(3)]
        return [r for r in rows if start.timestamp() <= r["time"] - 7200 < end.timestamp()] or rows[:0]


def test_us_dst_and_offset() -> None:
    assert not mx.us_dst(datetime(2024, 1, 10, tzinfo=UTC))
    assert mx.us_dst(datetime(2024, 7, 1, tzinfo=UTC))
    assert mx.server_offset_h(JAN, "auto-ny") == 2.0
    assert mx.server_offset_h(int(datetime(2024, 7, 1, 12, tzinfo=UTC).timestamp()), "auto-ny") == 3.0
    assert mx.server_offset_h(JAN, "0") == 0.0


def test_check_offset_flags_wrong_clock_only_when_tick_is_live() -> None:
    now = datetime(2024, 1, 10, 12, 0, tzinfo=UTC).timestamp()
    assert mx.check_offset(int(now + 7200 + 5), now, "auto-ny") is None
    assert "UTC+0.0" in (mx.check_offset(int(now + 3), now, "auto-ny") or "")
    assert mx.check_offset(int(now - 3 * 86400 + 1234), now, "auto-ny") is None  # weekend: stale tick


def test_bar_rows_converts_server_time_and_spread() -> None:
    rows = mx.bar_rows([{"time": JAN, "open": 1, "high": 2, "low": 0.5, "close": 1.5, "tick_volume": 7, "spread": 30}],
                       0.01, "auto-ny")
    assert rows == [[(JAN - 7200) * 1000, "2024-01-10 02:00", 1.0, 2.0, 0.5, 1.5, 7, 0.3]]


def test_export_writes_csv_and_specs(tmp_path: Path) -> None:
    fake = FakeMt5()
    rc = mx.main(["--out", str(tmp_path), "--symbols", "XAUUSD", "--timeframes", "H1", "--since", "2024-01-01",
                  "--map", "XAUUSD=GOLD"], module=fake, env=ENV)
    assert rc == 0 and fake.shut
    rows = list(csv.reader((tmp_path / "XAUUSD_H1.csv").open()))
    assert rows[0][0] == "time_ms" and len(rows) == 4
    assert int(rows[1][0]) == (JAN - 7200) * 1000 and float(rows[1][7]) == pytest.approx(0.3)
    meta = json.loads((tmp_path / "symbols.json").read_text())
    assert meta["symbols"]["XAUUSD"]["swap_long"] == -50.0 and meta["symbols"]["XAUUSD"]["bars"] == {"H1": 3}
    assert "123" not in (tmp_path / "symbols.json").read_text() and "pw" not in (tmp_path / "symbols.json").read_text()


def test_resolve_picks_shortest_match() -> None:
    assert mx.resolve(FakeMt5(), "XAUUSD", {}) == "GOLD"
    assert mx.resolve(FakeMt5(), "EURUSD", {}) is None


def test_refuses_non_demo_account(tmp_path: Path) -> None:
    fake = FakeMt5(trade_mode=2)
    assert mx.main(["--out", str(tmp_path), "--map", "XAUUSD=GOLD", "--symbols", "XAUUSD"], module=fake, env=ENV) == 2
    assert fake.shut and not (tmp_path / "symbols.json").exists()


def test_wrong_server_clock_aborts(tmp_path: Path) -> None:
    import time as _t
    fake = FakeMt5(tick_time=int(_t.time()))  # live tick at UTC+0 while auto-ny expects +2/+3
    with pytest.raises(RuntimeError, match="utc-offset"):
        mx.main(["--out", str(tmp_path), "--map", "XAUUSD=GOLD", "--symbols", "XAUUSD", "--timeframes", "H1"],
                module=fake, env=ENV)
    assert fake.shut


def test_missing_credentials_names_only() -> None:
    with pytest.raises(RuntimeError, match="MT5_DEMO_LOGIN"):
        mx.main(["--symbols", "XAUUSD"], module=FakeMt5(), env={})
