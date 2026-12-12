"""Fed H.10 daily FX import: parsing, pair derivation, cache layout, download retries, CLI."""
from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
import yaml

from fluyt.backtest.__main__ import main as bt_main
from fluyt.backtest.data import DataError, KlineCache, day_start_ms, load_bars
from fluyt.backtest.fred import (
    FRED_URL,
    fetch_text,
    import_h10,
    pair_series,
    parse_rates,
    raw_path,
    write_cache,
)
from fluyt.config import AppConfig, load_config

D = Decimal
CSV = """Date,Country,Exchange rate
2026-01-02,Euro,0.8500
2026-01-02,Japan,150.00
2026-01-02,Australia,1.6000
2026-01-05,Euro,0.8000
2026-01-05,Japan,
2026-01-05,Australia,1.5000
2026-01-06,Euro,0.8000
2026-01-06,Japan,151.20
2026-01-06,Australia,1.5120
"""


def fx_app(tmp_path: Path) -> AppConfig:
    syms = ("EURUSD", "USDJPY", "AUDJPY")
    return AppConfig.model_validate({
        "risk": {"max_position_notional_per_asset": {c: 1e6 for c in ("stock", "fx", "crypto", "commodity")},
                 "max_position_notional_per_class": {c: 1e6 for c in ("stock", "fx", "crypto", "commodity")},
                 "max_total_exposure": 1e6, "max_order_notional": 1e6, "max_daily_loss": 1e6,
                 "symbols": {s: {"asset_class": "fx"} for s in syms}},
        "instruments": {
            "EURUSD": {"venue": "oanda", "venue_symbol": "EUR_USD", "base_asset": "EUR", "quote_ccy": "USD"},
            "USDJPY": {"venue": "oanda", "venue_symbol": "USD_JPY", "base_asset": "USD", "quote_ccy": "JPY"},
            "AUDJPY": {"venue": "oanda", "venue_symbol": "AUD_JPY", "base_asset": "AUD", "quote_ccy": "JPY"},
        },
        "feeds": {"fx": {"JPY": {"fixed_rate": "0.0066"}}},
        "backtest": {"data_dir": str(tmp_path / "klines"), "fx_rates": {"JPY": "0.0066"},
                     "max_volume_participation": None, "http_retries": 2},
    })


def test_parse_rates_skips_holiday_blanks() -> None:
    r = parse_rates(CSV)
    assert r["Japan"] == {date(2026, 1, 2): D("150.00"), date(2026, 1, 6): D("151.20")}
    assert len(r["Euro"]) == 3


@pytest.mark.parametrize("text", [
    "Day,Country,Rate\n",  # header
    "Date,Country,Exchange rate\n2026-01-02,Euro\n",  # short row
    "Date,Country,Exchange rate\n2026-13-02,Euro,0.8\n",  # bad date
    "Date,Country,Exchange rate\n2026-01-02,Euro,abc\n",  # bad number
    "Date,Country,Exchange rate\n2026-01-02,Euro,0\n",  # non-positive
    "Date,Country,Exchange rate\n2026-01-02,Euro,0.8\n2026-01-02,Euro,0.9\n",  # conflicting duplicate
    "",
])
def test_parse_rates_rejects_malformed(text: str) -> None:
    with pytest.raises(DataError):
        parse_rates(text)


def test_pair_series_inverts_and_crosses() -> None:
    r = parse_rates(CSV)
    assert pair_series(r, "EURUSD") == {date(2026, 1, 2): D("1.17647"), date(2026, 1, 5): D("1.25000"),
                                        date(2026, 1, 6): D("1.25000")}
    assert pair_series(r, "USDJPY") == {date(2026, 1, 2): D("150.000"), date(2026, 1, 6): D("151.200")}
    # AUDJPY = JPY per USD / AUD per USD, only on days with both legs (Jan 5 has no yen rate)
    assert pair_series(r, "AUDJPY") == {date(2026, 1, 2): D("93.750"), date(2026, 1, 6): D("100.000")}
    with pytest.raises(DataError, match="not derivable"):
        pair_series(r, "XAUUSD")
    with pytest.raises(DataError, match="United Kingdom"):
        pair_series(r, "GBPUSD")


def test_write_cache_fills_every_day_and_respects_existing(tmp_path: Path) -> None:
    c = KlineCache(tmp_path)
    s = {date(2026, 1, 2): D("1.1"), date(2026, 1, 5): D("1.2")}
    assert write_cache(c, "oanda", "EUR_USD", s, date(2026, 1, 2), date(2026, 1, 5)) == 4
    assert c.read_day("oanda", "EUR_USD", "1d", date(2026, 1, 3)) == []  # weekend: empty day file
    [k] = c.read_day("oanda", "EUR_USD", "1d", date(2026, 1, 5)) or []
    assert (k.open_ms, k.open, k.high, k.low, k.close, k.volume) == (
        day_start_ms(date(2026, 1, 5)), D("1.2"), D("1.2"), D("1.2"), D("1.2"), D(0))
    assert write_cache(c, "oanda", "EUR_USD", {}, date(2026, 1, 2), date(2026, 1, 5)) == 0
    assert write_cache(c, "oanda", "EUR_USD", {}, date(2026, 1, 2), date(2026, 1, 5), overwrite=True) == 4
    assert c.read_day("oanda", "EUR_USD", "1d", date(2026, 1, 5)) == []


async def test_import_from_local_file_then_load_bars(tmp_path: Path) -> None:
    app = fx_app(tmp_path)
    src = tmp_path / "h10.csv"
    src.write_text(CSV)
    res = await import_h10(app, ["EURUSD", "USDJPY", "AUDJPY"], date(2026, 1, 1), date(2026, 1, 31),
                           source=str(src))
    # the file ends on Jan 6: later days stay uncached instead of being written as "no trading"
    assert res.written == {"EURUSD": 6, "USDJPY": 6, "AUDJPY": 6}
    assert res.first_last["USDJPY"] == (date(2026, 1, 2), date(2026, 1, 6))
    rep = load_bars(app, ["EURUSD", "USDJPY"], "1d", date(2026, 1, 1), date(2026, 1, 6))
    assert [b.close for b in rep.bars["EURUSD"]] == [D("1.17647"), D("1.25000"), D("1.25000")]
    jpy = rep.bars["USDJPY"]
    assert [b.close for b in jpy] == [D("150.000") * D("0.0066"), D("151.200") * D("0.0066")]
    assert jpy[0].end_ts - jpy[0].start_ts == 86400 and jpy[0].open == jpy[0].close
    with pytest.raises(DataError, match="not cached"):
        load_bars(app, ["EURUSD"], "1d", date(2026, 1, 1), date(2026, 1, 7))


async def test_import_rejects_unknown_symbols(tmp_path: Path) -> None:
    app = fx_app(tmp_path)
    with pytest.raises(DataError, match="not in instruments"):
        await import_h10(app, ["GBPUSD"], date(2026, 1, 1), date(2026, 1, 2), source="x")
    with pytest.raises(ValueError, match="end before start"):
        await import_h10(app, ["EURUSD"], date(2026, 1, 2), date(2026, 1, 1), source="x")


async def _noop(_: float) -> None:
    return None


async def test_fetch_retries_then_caches_raw_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[httpx.Request] = []

    def handler(r: httpx.Request) -> httpx.Response:
        calls.append(r)
        return httpx.Response(503) if len(calls) < 3 else httpx.Response(200, text=CSV)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        assert await fetch_text(FRED_URL, client=c, retries=3, sleep=_noop) == CSV
    assert len(calls) == 3 and calls[0].url.host == "raw.githubusercontent.com"

    calls.clear()
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404))) as c:
        with pytest.raises(DataError, match="HTTP 404"):
            await fetch_text(FRED_URL, client=c, sleep=_noop)

    def boom(r: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down")
    async with httpx.AsyncClient(transport=httpx.MockTransport(boom)) as c:
        with pytest.raises(DataError, match="gave up after 3 tries: ConnectError"):
            await fetch_text(FRED_URL, client=c, retries=2, sleep=_noop)

    # import_h10 downloads once into <data_dir>/fred/h10_daily.csv and reuses it
    import fluyt.backtest.fred as fred
    n = 0

    async def fake_fetch(url: str, **_: object) -> str:
        nonlocal n
        n += 1
        return CSV
    monkeypatch.setattr(fred, "fetch_text", fake_fetch)
    app = fx_app(tmp_path)
    await import_h10(app, ["EURUSD"], date(2026, 1, 2), date(2026, 1, 6))
    await import_h10(app, ["EURUSD"], date(2026, 1, 2), date(2026, 1, 6), overwrite=True)
    assert n == 1 and raw_path(app).read_text() == CSV
    await import_h10(app, ["EURUSD"], date(2026, 1, 2), date(2026, 1, 6), refresh=True)
    assert n == 2


def test_cli_import_fred(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    app = fx_app(tmp_path)
    cfg = tmp_path / "fx.yaml"
    cfg.write_text(yaml.safe_dump(json.loads(app.model_dump_json())))
    src = tmp_path / "h10.csv"
    src.write_text(CSV)
    rc = bt_main(["--config", str(cfg), "import-fred", "--symbols", "EURUSD,AUDJPY",
                  "--start", "2026-01-01", "--end", "2026-01-06", "--source", str(src)])
    assert rc == 0
    out = capsys.readouterr().out
    assert "EURUSD: wrote 6 day files" in out and "AUDJPY: wrote 6 day files" in out


def test_committed_fx_backtest_config_loads() -> None:
    app = load_config(Path(__file__).resolve().parents[2] / "config" / "fluyt.fx-backtest.yaml", env={})
    s = app.strategies["fx_trend"]
    assert s.interval == "1d" and not s.enabled
    strat = s.factory()()
    assert set(strat.symbols) <= set(app.risk.symbols) and set(strat.symbols) <= set(app.instruments)
    assert app.backtest.max_volume_participation is None and app.backtest.allow_short
    assert app.backtest.max_fill_wait_s >= 4 * 86400  # Friday close -> Monday (+ holiday)
    # a capped pair's flip (short max -> long max) must pass the gate's single-order cap
    assert app.risk.max_order_notional >= 2 * D(strat.max_notional)
    assert app.risk.asset_limit("EURUSD") >= D(strat.max_notional)
