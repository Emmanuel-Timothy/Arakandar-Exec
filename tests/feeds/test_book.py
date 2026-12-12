from __future__ import annotations

import asyncio
from decimal import Decimal as D

from fluyt.feeds.book import PriceBook
from fluyt.feeds.config import FeedsConfig, FxRateConfig
from fluyt.feeds.events import FeedEventKind as K
from fluyt.feeds.fx import FxRates
from tests.feeds.conftest import BTC, T0, USDT_LIVE, Clock, Events, Gate


def mk(fx_cfg=None, **cfg):
    clock, gate, ev = Clock(), Gate(), Events()
    fx = FxRates("USD", {"USDT": fx_cfg or USDT_LIVE}, clock)
    book = PriceBook({"BTCUSD": BTC}, fx, FeedsConfig(**cfg), gate, ev, clock)
    return book, gate, ev, clock


def ref(book, mid="1", ts=T0):
    book.on_quote("binance", "USDCUSDT", D(mid), D(mid), ts)


def test_no_fx_reference_at_startup_is_silent_for_a_grace_then_alerts():
    book, gate, ev, clock = mk()  # silent_after_s default 15
    book.on_quote("binance", "BTCUSDT", D(100), D(102), clock.t)
    assert book.latest("BTCUSD") is None and ev.kinds(K.FX_UNAVAILABLE) == []  # fails closed, quietly
    clock.t += 16
    book.on_quote("binance", "BTCUSDT", D(100), D(102), clock.t)
    assert book.latest("BTCUSD") is None and len(ev.kinds(K.FX_UNAVAILABLE)) == 1


def test_no_fx_rate_means_no_price_and_one_event():
    book, gate, ev, clock = mk()
    clock.t += 16  # past the startup grace
    book.on_quote("binance", "BTCUSDT", D(100), D(102), T0)
    book.on_quote("binance", "BTCUSDT", D(100), D(102), T0)
    assert gate.prices == [] and book.latest("BTCUSD") is None
    assert len(ev.kinds(K.FX_UNAVAILABLE)) == 1
    ref(book)
    book.on_quote("binance", "BTCUSDT", D(100), D(102), T0)
    assert gate.prices == [("BTCUSD", D(101), T0)]
    assert len(ev.kinds(K.FX_RECOVERED)) == 1


def test_price_converted_to_base_currency():
    book, gate, _, _ = mk(USDT_LIVE.model_copy(update={"max_deviation_pct": D(50)}))
    ref(book, "1.25")  # 1 USDT = 0.8 USD
    book.on_quote("binance", "BTCUSDT", D(100), D(100), T0)
    q = book.latest("BTCUSD")
    assert q.price == D(80) and q.ts == T0
    assert gate.prices[-1][1] == D(80)


def test_fixed_rate():
    book, gate, _, _ = mk(FxRateConfig(fixed_rate=D(1)))
    book.on_quote("binance", "BTCUSDT", D(100), D(100), T0)
    assert gate.prices == [("BTCUSD", D(100), T0)]


def test_invalid_quotes_skipped():
    book, gate, _, _ = mk(FxRateConfig(fixed_rate=D(1)), max_spread_pct=D(1))
    for b, a in [("0", "1"), ("-1", "1"), ("101", "100"), ("100", "105"), ("NaN", "1"), ("Infinity", "1")]:
        book.on_quote("binance", "BTCUSDT", D(b), D(a), T0)
    assert gate.prices == [] and book.rejected == 6


def test_unknown_symbol_ignored():
    book, gate, _, _ = mk()
    book.on_quote("binance", "ETHUSDT", D(1), D(1), T0)
    book.on_quote("other", "BTCUSDT", D(1), D(1), T0)
    assert gate.prices == [] and book.rejected == 0


def test_out_of_order_tick_dropped():
    book, gate, _, _ = mk(FxRateConfig(fixed_rate=D(1)))
    book.on_quote("binance", "BTCUSDT", D(100), D(100), T0 + 1)
    book.on_quote("binance", "BTCUSDT", D(101), D(101), T0)
    assert book.latest("BTCUSD").price == D(100) and len(gate.prices) == 1


def test_jump_needs_confirmation():
    book, gate, ev, _ = mk(FxRateConfig(fixed_rate=D(1)), max_jump_pct=D(10), jump_confirm_ticks=3)
    book.on_quote("binance", "BTCUSDT", D(100), D(100), T0)
    book.on_quote("binance", "BTCUSDT", D(200), D(200), T0 + 1)  # held
    book.on_quote("binance", "BTCUSDT", D(101), D(101), T0 + 2)  # normal: resets counter
    book.on_quote("binance", "BTCUSDT", D(200), D(200), T0 + 3)
    book.on_quote("binance", "BTCUSDT", D(200), D(200), T0 + 4)
    assert book.latest("BTCUSD").price == D(101)
    book.on_quote("binance", "BTCUSDT", D(200), D(200), T0 + 5)  # 3rd in a row: accepted
    assert book.latest("BTCUSD").price == D(200)
    assert [p for _, p, _ in gate.prices] == [D(100), D(101), D(200)]
    assert len(ev.kinds(K.ERROR)) == 2


def test_gate_exception_does_not_break_book():
    book, _, ev, _ = mk(FxRateConfig(fixed_rate=D(1)))

    class Bad:
        def update_price(self, *a):
            raise RuntimeError("x")

    book._gate = Bad()
    book.on_quote("binance", "BTCUSDT", D(1), D(1), T0)
    assert book.latest("BTCUSD").price == D(1) and ev.kinds(K.ERROR)


def test_event_callback_exception_swallowed():
    clock = Clock()
    fx = FxRates("USD", {"USDT": USDT_LIVE}, clock)

    def boom(_):
        raise RuntimeError("monitor down")

    book = PriceBook({"BTCUSD": BTC}, fx, FeedsConfig(), Gate(), boom, clock)
    book.on_quote("binance", "BTCUSDT", D(1), D(1), T0)  # fx_unavailable -> callback raises


def test_subscriber_drops_oldest_when_full():
    async def body():
        book, _, _, _ = mk(FxRateConfig(fixed_rate=D(1)))
        q = book.subscribe(maxsize=2)
        for i in range(1, 4):
            book.on_quote("binance", "BTCUSDT", D(100 + i), D(100 + i), T0 + i)
        got = [q.get_nowait().price for _ in range(2)]
        assert got == [D(102), D(103)]
        book.unsubscribe(q)
        book.on_quote("binance", "BTCUSDT", D(104), D(104), T0 + 5)
        assert q.empty()

    asyncio.run(body())


def test_venue_symbols_include_fx_refs():
    book, *_ = mk()
    assert book.venue_symbols("binance") == {"BTCUSDT", "USDCUSDT"}


def test_book_passes_quote_currency_price_to_gate_and_quote():
    from fluyt.feeds.book import PriceBook
    from fluyt.feeds.config import FeedsConfig, FxRateConfig
    from fluyt.feeds.fx import FxRates
    from fluyt.instruments import Instrument
    from tests.feeds.conftest import Clock, Gate
    clock, gate = Clock(), Gate()
    calls: list = []
    gate.update_price = lambda *a: calls.append(a)  # type: ignore[method-assign]
    fx = FxRates("USD", {"JPY": FxRateConfig(fixed_rate=D("0.0066"))}, clock)
    ins = {"AUDJPY": Instrument(venue="oanda", venue_symbol="AUD_JPY", base_asset="AUD", quote_ccy="JPY")}
    book = PriceBook(ins, fx, FeedsConfig(), gate, None, clock)
    book.on_quote("oanda", "AUD_JPY", D("99.9"), D("100.1"), clock.t)
    assert calls == [("AUDJPY", D("0.66"), clock.t, D("100.0"))]
    q = book.latest("AUDJPY")
    assert q is not None and q.quote_price == D("100.0") and q.price == D("0.66")
