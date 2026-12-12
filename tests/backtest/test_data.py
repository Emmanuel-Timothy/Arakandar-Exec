from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from fluyt.backtest.data import DataError, KlineCache, day_start_ms, fx_rate, load_bars, parse_kline
from fluyt.backtest.download import BinanceKlineClient, DownloadError, download
from tests.fixtures.config import app_config

D = Decimal
DAY = date(2026, 1, 1)
H = 3_600_000


def krow(ms: int, o: str = "100", h: str = "110", lo: str = "90", c: str = "105", v: str = "5") -> list:
    return [ms, o, h, lo, c, v, ms + H - 1, "0", 1, "0", "0", "0"]


def day_rows(d: date = DAY, n: int = 24, base: int = 100) -> list[list]:
    s = day_start_ms(d)
    return [krow(s + i * H, str(base + i), str(base + i + 10), str(base + i - 10), str(base + i + 1)) for i in range(n)]


# ---- parsing / cache ----

def test_parse_kline_validates() -> None:
    k = parse_kline(krow(0))
    assert (k.open, k.high, k.low, k.close, k.volume) == (D(100), D(110), D(90), D(105), D(5))
    for bad in (krow(0, h="99"), krow(0, lo="106"), krow(0, o="0"), krow(0, v="-1"), krow(0, c="NaN"),
                ["x", "1"], [0, "a", "1", "1", "1", "1"]):
        with pytest.raises(DataError):
            parse_kline(bad)


def test_cache_roundtrip_and_atomic(tmp_path: Path) -> None:
    c = KlineCache(tmp_path)
    rows = [parse_kline(r) for r in day_rows()]
    p = c.write_day("binance", "BTCUSDT", "1h", DAY, list(reversed(rows)))
    assert p == tmp_path / "binance/BTCUSDT/1h/2026-01-01.csv"
    assert not list(p.parent.glob("*.tmp"))
    assert c.read_day("binance", "BTCUSDT", "1h", DAY) == rows  # sorted
    assert c.read_day("binance", "BTCUSDT", "1h", date(2026, 1, 2)) is None
    with pytest.raises(DataError):
        c.write_day("binance", "BTCUSDT", "1h", date(2026, 1, 2), rows)  # wrong day
    p.write_text("garbage\n")
    with pytest.raises(DataError):
        c.read_day("binance", "BTCUSDT", "1h", DAY)


def test_load_bars_converts_fx_and_reports_gaps(tmp_path: Path) -> None:
    app = app_config(backtest={"fx_rates": {"USDT": "0.5"}, "data_dir": str(tmp_path)})
    c = KlineCache(tmp_path)
    rows = [parse_kline(r) for r in day_rows()]
    del rows[5]
    c.write_day("binance", "BTCUSDT", "1h", DAY, rows)
    rep = load_bars(app, ["BTCUSD"], "1h", DAY, DAY)
    bs = rep.bars["BTCUSD"]
    assert len(bs) == 23 and rep.gaps == {"BTCUSD": 1}
    b0 = bs[0]
    assert b0.symbol == "BTCUSD" and b0.start_ts == day_start_ms(DAY) / 1000 and b0.end_ts == b0.start_ts + 3600
    assert (b0.open, b0.close, b0.volume) == (D(50), D("50.5"), D(5))  # USDT * 0.5


def test_load_bars_missing_days_fail(tmp_path: Path) -> None:
    app = app_config(backtest={"data_dir": str(tmp_path)})
    KlineCache(tmp_path).write_day("binance", "BTCUSDT", "1h", DAY, [parse_kline(r) for r in day_rows()])
    with pytest.raises(DataError, match="2026-01-02"):
        load_bars(app, ["BTCUSD"], "1h", DAY, date(2026, 1, 2))
    with pytest.raises(DataError):
        load_bars(app, ["DOGEUSD"], "1h", DAY, DAY)
    with pytest.raises(ValueError):
        load_bars(app, ["BTCUSD"], "7m", DAY, DAY)


def test_fx_rate_sources() -> None:
    app = app_config()
    assert fx_rate(app, "USD") == 1
    assert fx_rate(app, "USDT") == 1  # feeds.fx fixed_rate
    assert fx_rate(app_config(backtest={"fx_rates": {"USDT": "0.99"}}), "USDT") == D("0.99")
    live = app_config(feeds={"fx": {"USDT": {"venue": "binance", "venue_symbol": "USDCUSDT", "invert": True}}})
    with pytest.raises(DataError, match="backtest.fx_rates"):
        fx_rate(live, "USDT")  # a live reference rate is never guessed


# ---- download ----

class FakeApi:
    def __init__(self, rows: list[list], script: list[int] | None = None) -> None:
        self.rows, self.script, self.calls = rows, list(script or []), []

    def __call__(self, req: httpx.Request) -> httpx.Response:
        self.calls.append(dict(req.url.params))
        if self.script:
            return httpx.Response(self.script.pop(0), headers={"Retry-After": "0"}, text="nope")
        p = req.url.params
        s, e, lim = int(p["startTime"]), int(p["endTime"]), int(p["limit"])
        out = [r for r in self.rows if s <= r[0] <= e][:lim]
        return httpx.Response(200, content=json.dumps(out))


def client(api: FakeApi) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(api))


async def _noop(_: float) -> None:
    return None


async def test_fetch_paginates() -> None:
    s = day_start_ms(DAY)
    rows = [krow(s + i * 60_000) for i in range(2500)]  # 1m klines
    api = FakeApi(rows)
    async with client(api) as c:
        ks = await BinanceKlineClient(c, "https://x", sleep=_noop).fetch("BTCUSDT", "1m", s, s + 2500 * 60_000)
    assert len(ks) == 2500 and len(api.calls) == 3
    assert [k.open_ms for k in ks] == [r[0] for r in rows]


async def test_fetch_retries_transient_then_succeeds_and_gives_up() -> None:
    s = day_start_ms(DAY)
    api = FakeApi(day_rows(), script=[429, 503])
    async with client(api) as c:
        ks = await BinanceKlineClient(c, "https://x", retries=2, sleep=_noop).fetch("BTCUSDT", "1h", s, s + 86_400_000)
    assert len(ks) == 24 and len(api.calls) == 3
    api = FakeApi(day_rows(), script=[500, 500, 500])
    async with client(api) as c:
        with pytest.raises(DownloadError, match="gave up"):
            await BinanceKlineClient(c, "https://x", retries=2, sleep=_noop).fetch("BTCUSDT", "1h", s, s + 1)
    api = FakeApi(day_rows(), script=[400])
    async with client(api) as c:
        with pytest.raises(DownloadError, match="HTTP 400"):
            await BinanceKlineClient(c, "https://x", retries=5, sleep=_noop).fetch("BTCUSDT", "1h", s, s + 1)
    assert len(api.calls) == 1  # client errors are not retried


async def test_fetch_retries_transport_errors() -> None:
    n = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal n
        n += 1
        if n == 1:
            raise httpx.ConnectError("down")
        return httpx.Response(200, content=json.dumps(day_rows()))

    s = day_start_ms(DAY)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
        ks = await BinanceKlineClient(c, "https://x", sleep=_noop).fetch("BTCUSDT", "1h", s, s + 86_400_000)
    assert len(ks) == 24 and n == 2


async def test_download_caches_finished_days_only(tmp_path: Path) -> None:
    app = app_config(backtest={"data_dir": str(tmp_path)})
    d2 = date(2026, 1, 2)
    api = FakeApi(day_rows() + day_rows(d2))
    now = (day_start_ms(d2) + 3 * H) / 1000  # Jan 2 not finished
    async with client(api) as c:
        s = await download(app, ["BTCUSD"], "1h", DAY, d2, client=c, now=lambda: now)
        assert len(s.written) == 1 and s.skipped_incomplete_day == ["BTCUSDT 1h 2026-01-02"]
        s2 = await download(app, ["BTCUSD"], "1h", DAY, DAY, client=c, now=lambda: now)
        assert s2.skipped_cached == 1 and not s2.written
        s3 = await download(app, ["BTCUSD"], "1h", DAY, DAY, client=c, now=lambda: now, overwrite=True)
        assert len(s3.written) == 1
    assert len(load_bars(app, ["BTCUSD"], "1h", DAY, DAY).bars["BTCUSD"]) == 24


async def test_download_batches_consecutive_days_and_splits_by_day(tmp_path: Path) -> None:
    """Daily klines: 30 missing days in one request, not 30; a cached day in the middle splits the
    run; days before listing are cached empty; every day file holds exactly its own kline."""
    app = app_config(backtest={"data_dir": str(tmp_path)})
    first = date(2026, 1, 1)
    rows = [krow(day_start_ms(first) + i * 86_400_000, h="200", c=str(100 + i)) for i in range(2, 30)]  # listed Jan 3
    api = FakeApi(rows)
    now = (day_start_ms(date(2026, 3, 1))) / 1000
    KlineCache(tmp_path).write_day("binance", "BTCUSDT", "1d", date(2026, 1, 10),
                                   [parse_kline(rows[7])])
    async with client(api) as c:
        s = await download(app, ["BTCUSD"], "1d", first, date(2026, 1, 30), client=c, now=lambda: now)
    assert s.skipped_cached == 1 and len(s.written) == 29
    assert len(api.calls) == 2  # Jan 1-9 and Jan 11-30
    cache = KlineCache(tmp_path)
    assert cache.read_day("binance", "BTCUSDT", "1d", date(2026, 1, 1)) == []
    for i in range(2, 30):
        d = date(2026, 1, 1 + i)
        [k] = cache.read_day("binance", "BTCUSDT", "1d", d) or [None]
        assert k is not None and k.open_ms == day_start_ms(d) and k.close == D(100 + i)


async def test_download_hourly_chunks_stay_within_one_page(tmp_path: Path) -> None:
    app = app_config(backtest={"data_dir": str(tmp_path)})
    start = date(2026, 1, 1)
    rows = [r for i in range(50) for r in day_rows(date.fromordinal(start.toordinal() + i))]
    api = FakeApi(rows)
    end = date.fromordinal(start.toordinal() + 49)
    async with client(api) as c:
        s = await download(app, ["BTCUSD"], "1h", start, end, client=c, now=lambda: 4e9)
    assert len(s.written) == 50
    assert len(api.calls) == 2  # 41 days (984 klines) + 9 days; never more than a page per call
    assert len(load_bars(app, ["BTCUSD"], "1h", start, end).bars["BTCUSD"]) == 50 * 24
