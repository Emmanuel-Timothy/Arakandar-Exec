from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from fluyt.backtest.__main__ import main as bt_main
from fluyt.backtest.data import DataError, day_start_ms, load_bars
from fluyt.backtest.download import download
from fluyt.backtest.oanda import OandaCandleClient, OandaDownloadError
from tests.fixtures.config import app_config

DAY = date(2026, 1, 5)  # Monday
H = 3_600_000


def candle(ms: int, c: str = "1.1005", complete: bool = True) -> dict:
    x = Decimal(c)
    return {"complete": complete, "volume": 321, "time": f"{ms / 1000:.9f}",
            "mid": {"o": str(x), "h": str(x * 2), "l": str(x / 2), "c": c}}


class Api:
    def __init__(self, candles: list[dict], fail: int = 0) -> None:
        self.candles, self.fail, self.reqs = candles, fail, []

    def __call__(self, r: httpx.Request) -> httpx.Response:
        self.reqs.append(r)
        if self.fail:
            self.fail -= 1
            return httpx.Response(503)
        lo, hi = float(r.url.params["from"]) * 1000, float(r.url.params["to"]) * 1000
        return httpx.Response(200, json={"candles": [c for c in self.candles
                                                     if lo <= float(c["time"]) * 1000 < hi]})


async def _noop(_: float) -> None:
    return None


def fx_app(tmp: Path, **bt):
    return app_config(
        backtest={"data_dir": str(tmp), **bt},
        risk={"symbols": {"EURUSD": {"asset_class": "fx"}, "USDJPY": {"asset_class": "fx"},
                          "BTCUSD": {"asset_class": "crypto"}, "ETHUSD": {"asset_class": "crypto"}}},
        instruments={
            "EURUSD": {"venue": "oanda", "venue_symbol": "EUR_USD", "base_asset": "EUR", "quote_ccy": "USD",
                       "hours": "fx"},
            "USDJPY": {"venue": "oanda", "venue_symbol": "USD_JPY", "base_asset": "USD", "quote_ccy": "JPY",
                       "hours": "fx"},
            "BTCUSD": {"venue": "binance", "venue_symbol": "BTCUSDT", "base_asset": "BTC", "quote_ccy": "USDT"},
        },
        feeds={"fx": {"USDT": {"fixed_rate": 1}, "JPY": {"fixed_rate": "0.0066"}}})


async def test_fetch_params_auth_complete_only_and_retry() -> None:
    s = day_start_ms(DAY)
    api = Api([candle(s + i * H) for i in range(24)] + [candle(s + 24 * H, complete=False)], fail=1)
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as c:
        ks = await OandaCandleClient(c, "https://api-fxpractice.oanda.com", "tok", sleep=_noop).fetch(
            "EUR_USD", "1h", s, s + 25 * H)
    assert len(ks) == 24 and ks[0].open_ms == s and ks[0].close == Decimal("1.1005") and ks[0].volume == 321
    r = api.reqs[-1]
    assert r.url.path == "/v3/instruments/EUR_USD/candles" and r.headers["Authorization"] == "Bearer tok"
    assert (r.url.params["price"], r.url.params["granularity"], r.url.params["alignmentTimezone"]) == ("M", "H1", "UTC")


async def test_fetch_gives_up_and_rejects_unsupported_interval() -> None:
    async with httpx.AsyncClient(transport=httpx.MockTransport(Api([], fail=99))) as c:
        cl = OandaCandleClient(c, "https://x", "tok", retries=2, sleep=_noop)
        with pytest.raises(OandaDownloadError, match="gave up after 3"):
            await cl.fetch("EUR_USD", "1h", 0, H)
        with pytest.raises(DataError, match="no '3m'"):
            await cl.fetch("EUR_USD", "3m", 0, H)


async def test_download_routes_oanda_needs_token_and_loads_with_fx(tmp_path: Path) -> None:
    app = fx_app(tmp_path)
    with pytest.raises(OandaDownloadError, match="OANDA_PRACTICE_API_TOKEN"):
        await download(app, ["EURUSD"], "1h", DAY, DAY, env={})
    s = day_start_ms(DAY)
    api = Api([candle(s + i * H, c="150.5") for i in range(24)])
    async with httpx.AsyncClient(transport=httpx.MockTransport(api)) as c:
        out = await download(app, ["EURUSD", "USDJPY"], "1h", DAY, date(2026, 1, 10), client=c,
                             env={"OANDA_PRACTICE_API_TOKEN": "tok"}, now=lambda: 2e9)
    assert len(out.written) == 12 and "USD_JPY 1h 2026-01-10 (0 klines)" in out.written  # Saturday: empty
    rep = load_bars(app, ["EURUSD", "USDJPY"], "1h", DAY, DAY)
    assert rep.bars["USDJPY"][0].close == Decimal("150.5") * Decimal("0.0066")
    assert all(r.url.host == "api-fxpractice.oanda.com" for r in api.reqs)


def test_backtest_cli_refuses_volume_cap_for_oanda(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import fluyt.backtest.__main__ as m
    monkeypatch.setattr(m, "load_config", lambda _: fx_app(tmp_path, max_volume_participation="0.1"))
    with pytest.raises(SystemExit, match="tick count"):
        bt_main(["run", "--strategy", "tests.fixtures.strategies:Counter", "--symbols", "EURUSD",
                 "--start", "2026-01-05", "--end", "2026-01-05"])
