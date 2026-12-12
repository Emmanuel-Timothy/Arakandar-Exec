"""EventCalendar: matching, windows, staleness; CSV and cache round trips; ForexFactory parser."""
from __future__ import annotations

import pytest

from fluyt.instruments import Instrument
from fluyt.models import AssetClass
from fluyt.news import forexfactory
from fluyt.news.calendar import (
    CalendarEvent,
    EventCalendar,
    Impact,
    build_calendar,
    load_cache,
    load_csv,
    parse_time,
    save_cache,
)
from fluyt.news.config import NewsConfig

T = parse_time("2026-12-16T19:00:00Z")  # a FOMC statement
INS = {
    "BTCUSD": Instrument(venue="binance", venue_symbol="BTCUSDT", base_asset="BTC", quote_ccy="USDT"),
    "EURUSD": Instrument(venue="oanda", venue_symbol="EUR_USD", base_asset="EUR", quote_ccy="USD", hours="fx"),
    "AUDJPY": Instrument(venue="oanda", venue_symbol="AUD_JPY", base_asset="AUD", quote_ccy="JPY", hours="fx"),
    "XAUUSD": Instrument(venue="oanda", venue_symbol="XAU_USD", base_asset="XAU", quote_ccy="USD",
                         hours="metals"),
}
SYMS = {"BTCUSD": AssetClass.CRYPTO, "EURUSD": AssetClass.FX, "AUDJPY": AssetClass.FX,
        "XAUUSD": AssetClass.COMMODITY, "AAPL": AssetClass.STOCK}


def cal(events=(), **kw) -> EventCalendar:
    kw.setdefault("sources", [])
    c = build_calendar(NewsConfig(enabled=True, files=[] if kw["sources"] else ["x.csv"], **kw), INS, SYMS)
    c.set_events(events)
    return c


def ev(cur="USD", title="FOMC Statement", ts=T, impact=Impact.HIGH) -> CalendarEvent:
    return CalendarEvent(ts, cur, impact, title)


def test_usd_event_blocks_usd_symbols_only():
    c = cal([ev()])
    for s in ("BTCUSD", "EURUSD", "XAUUSD"):  # BTC via USDT alias, gold via USD quote
        assert c.reason(s, SYMS[s], T) is not None, s
    assert c.reason("AUDJPY", AssetClass.FX, T) is None
    assert c.reason("AAPL", AssetClass.STOCK, T) is None  # no instrument, no class_currencies


def test_class_currencies_and_tags():
    c = cal([ev(), ev("CRYPTO", "ETF decision", T + 86400), ev("ALL", "G20", T + 2 * 86400)],
            class_currencies={AssetClass.STOCK: ["USD"]})
    assert c.reason("AAPL", AssetClass.STOCK, T)
    assert c.reason("BTCUSD", AssetClass.CRYPTO, T + 86400)
    assert c.reason("EURUSD", AssetClass.FX, T + 86400) is None
    assert all(c.reason(s, a, T + 2 * 86400) for s, a in SYMS.items())


def test_windows_default_and_title_override():
    c = cal([ev()])  # FOMC: 30m before, 60m after
    assert c.reason("EURUSD", AssetClass.FX, T - 1801) is None
    assert c.reason("EURUSD", AssetClass.FX, T - 1800)
    assert c.reason("EURUSD", AssetClass.FX, T + 3600)
    assert c.reason("EURUSD", AssetClass.FX, T + 3601) is None
    c = cal([ev(title="ISM Manufacturing PMI")])  # default 15m / 15m
    assert c.reason("EURUSD", AssetClass.FX, T - 901) is None
    assert c.reason("EURUSD", AssetClass.FX, T + 900)
    assert c.reason("EURUSD", AssetClass.FX, T + 901) is None


def test_min_impact_filters():
    c = cal([ev(impact=Impact.MEDIUM, title="x")])
    assert c.reason("EURUSD", AssetClass.FX, T) is None
    c = cal([ev(impact=Impact.MEDIUM, title="x")], min_impact="medium")
    assert c.reason("EURUSD", AssetClass.FX, T)


def test_reason_text_names_event():
    r = cal([ev(), ev("EUR", "German CPI")]).reason("EURUSD", AssetClass.FX, T)
    assert "FOMC Statement" in r and "+1 more" in r


def test_stale_blocks_by_default_then_clears_on_refresh():
    now = [T]
    c = build_calendar(NewsConfig(enabled=True, stale_after_s=3600), INS, SYMS, clock=lambda: now[0])
    assert c.reason("AUDJPY", AssetClass.FX, T + 10) is None
    assert "never refreshed" in c.reason("AUDJPY", AssetClass.FX, T + 3601)
    c.set_events([], refreshed_ts=T + 3601)
    assert c.reason("AUDJPY", AssetClass.FX, T + 3602) is None
    assert "last refresh" in c.stale_reason(T + 3601 + 3601)


def test_stale_warn_only_and_files_only_never_stale():
    c = build_calendar(NewsConfig(enabled=True, on_stale="warn", stale_after_s=1), INS, SYMS, clock=lambda: T)
    assert c.stale_reason(T + 10) and c.reason("EURUSD", AssetClass.FX, T + 10) is None
    c = build_calendar(NewsConfig(enabled=True, sources=[], files=["a.csv"], stale_after_s=1), INS, SYMS,
                       clock=lambda: T)
    assert c.stale_reason(T + 10**6) is None


def test_upcoming_and_active():
    c = cal([ev(ts=T + 86400), ev()])
    assert [e.ts for e in c.upcoming(T - 1, 2 * 86400)] == [T, T + 86400]
    assert len(c.active(T)) == 1 and c.active(T + 10_000) == []


def test_csv_round_trip_and_bad_row(tmp_path):
    p = tmp_path / "ev.csv"
    p.write_text("time_utc,currency,impact,title\n2026-12-16T19:00:00Z,usd,High,FOMC Statement\n"
                 "2026-12-18 13:30,EUR,medium,x\n")
    rows = load_csv(p)
    assert rows[0] == CalendarEvent(T, "USD", Impact.HIGH, "FOMC Statement", "file")
    assert rows[1].ts == parse_time("2026-12-18T13:30:00+00:00")
    p.write_text("time_utc,currency,impact,title\nnot a date,USD,High,x\n")
    with pytest.raises(ValueError, match="ev.csv:2"):
        load_csv(p)


def test_cache_round_trip(tmp_path):
    p = tmp_path / "s" / "cal.json"
    save_cache(p, [ev(), ev("JPY", "BoJ", T + 5)], 123.0)
    events, r = load_cache(p)
    assert r == 123.0 and [e.title for e in events] == ["FOMC Statement", "BoJ"]


def test_config_requires_a_source():
    with pytest.raises(ValueError):
        NewsConfig(enabled=True, sources=[], files=[])
    with pytest.raises(ValueError):
        NewsConfig(windows=[{"match": "(", "before_s": 1, "after_s": 1}])


FF = """[
 {"title":"FOMC Statement","country":"USD","date":"2026-12-16T14:00:00-05:00","impact":"High","forecast":"","previous":""},
 {"title":"German ifo","country":"EUR","date":"2026-12-17T04:00:00-05:00","impact":"Medium","forecast":"","previous":""},
 {"title":"Bank Holiday","country":"JPY","date":"2026-12-18T00:00:00-05:00","impact":"Holiday","forecast":"","previous":""},
 {"title":"broken","country":"USD","date":"soon","impact":"High"}
]"""


def test_forexfactory_parse():
    rows = forexfactory.parse(FF)
    assert [(e.currency, e.impact) for e in rows] == [("USD", Impact.HIGH), ("EUR", Impact.MEDIUM),
                                                      ("JPY", Impact.HOLIDAY)]
    assert rows[0].ts == T and rows[0].source == "forexfactory"


@pytest.mark.parametrize("body", [b"<html>Request Denied</html>", b'{"a":1}', b'[{"x":1}]'])
def test_forexfactory_rejects_bad_bodies(body):
    with pytest.raises(forexfactory.CalendarFormatError):
        forexfactory.parse(body)


def test_forexfactory_empty_week_is_ok():
    assert forexfactory.parse(b"[]") == []


def test_symbols_for():
    c = cal()
    assert c.symbols_for(ev()) == ["BTCUSD", "EURUSD", "XAUUSD"]
    assert c.symbols_for(ev("JPY")) == ["AUDJPY"]
