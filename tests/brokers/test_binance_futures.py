"""Binance USD-M futures adapter against a stateful mock exchange (fapi.binance.com is not
reachable from the cloud sandbox; real testnet runs need a normal internet connection)."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl

import httpx
import pytest

from fluyt.brokers.binance import BinanceOrderClosedUnfilled, BinanceUnknownStatus
from fluyt.brokers.binance_futures import (
    MAINNET_URL, TESTNET_URL, BinanceFuturesBroker, BinanceFuturesConfig,
)
from fluyt.config import AppConfig, load_config
from fluyt.execution.broker import BrokerError, TransientBrokerError
from fluyt.models import AssetClass, Order, OrderType, Side
from tests.brokers.test_binance import Clock, Inst, Rates

KEY, SECRET = "fut-key-AAAA", "fut-secret-BBBB"
INSTS = {
    "BTCUSD": Inst("binance_futures", "BTCUSDT", "BTC", "USDT"),
    "ETHUSD": Inst("binance_futures", "ETHUSDT", "ETH", "USDT"),
    "SPOT": Inst("binance", "BNBUSDT", "BNB", "USDT"),  # other venue: ignored
}
LEV = {"BTCUSD": 2, "ETHUSD": 2}
PRICE = {"BTCUSDT": Decimal(100_000), "ETHUSDT": Decimal(3_000)}


def sym_info(s: str, base: str, contract: str = "PERPETUAL") -> dict[str, Any]:
    return {"symbol": s, "status": "TRADING", "contractType": contract, "baseAsset": base,
            "quoteAsset": "USDT", "filters": [
                {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "4529764", "tickSize": "0.1"},
                {"filterType": "LOT_SIZE", "minQty": "0.001", "maxQty": "1000", "stepSize": "0.001"},
                {"filterType": "MARKET_LOT_SIZE", "minQty": "0.001", "maxQty": "120", "stepSize": "0.001"},
                {"filterType": "MIN_NOTIONAL", "notional": "100"},
            ]}


class FakeFutures:
    """Stateful mock of the USD-M REST API: one-way netting positions, reduceOnly enforcement,
    order records, trades. `script` overrides (method, path) with queued responses/exceptions."""

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.requests: list[httpx.Request] = []
        self.script: dict[tuple[str, str], list[Any]] = {}
        self.orders: dict[str, dict[str, Any]] = {}
        self.trades: dict[int, list[dict[str, Any]]] = {}
        self.pos: dict[str, Decimal] = {}
        self.liq: dict[str, str] = {}
        self.dual, self.multi = False, False
        self.margin_type: dict[str, str] = {}
        self.leverage: dict[str, int] = {}
        self.equity = "10000"
        self.contract = "PERPETUAL"
        self.next_id = 100

    def params(self, req: httpx.Request) -> dict[str, str]:
        raw = req.content.decode() if req.method == "POST" else req.url.query.decode()
        return dict(parse_qsl(raw))

    def json(self, status: int, body: Any) -> httpx.Response:
        return httpx.Response(status, json=body, headers={"X-MBX-USED-WEIGHT-1M": "10"})

    def err(self, code: int, msg: str = "") -> httpx.Response:
        return self.json(400, {"code": code, "msg": msg})

    def handler(self, req: httpx.Request) -> httpx.Response:
        self.requests.append(req)
        key = (req.method, req.url.path)
        if self.script.get(key):
            step = self.script[key].pop(0)
            if isinstance(step, BaseException):
                raise step
            if isinstance(step, httpx.Response):
                return step
            if callable(step):
                return step(req)
        return self.default(req)

    def default(self, req: httpx.Request) -> httpx.Response:  # noqa: PLR0911
        p, path, m = self.params(req), req.url.path, req.method
        if path == "/fapi/v1/time":
            return self.json(200, {"serverTime": int(self.clock() * 1000)})
        if path == "/fapi/v1/exchangeInfo":
            return self.json(200, {"rateLimits": [
                {"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 2400},
                {"rateLimitType": "ORDERS", "interval": "MINUTE", "intervalNum": 1, "limit": 1200},
                {"rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 300}],
                "symbols": [sym_info("BTCUSDT", "BTC", self.contract), sym_info("ETHUSDT", "ETH"),
                            sym_info("XRPUSDT", "XRP")]})
        if path == "/fapi/v1/positionSide/dual":
            return self.json(200, {"dualSidePosition": self.dual})
        if path == "/fapi/v1/multiAssetsMargin":
            return self.json(200, {"multiAssetsMargin": self.multi})
        if path == "/fapi/v1/marginType":
            if self.margin_type.get(p["symbol"]) == p["marginType"]:
                return self.err(-4046, "No need to change margin type.")
            self.margin_type[p["symbol"]] = p["marginType"]
            return self.json(200, {"code": 200, "msg": "success"})
        if path == "/fapi/v1/leverage":
            self.leverage[p["symbol"]] = int(p["leverage"])
            return self.json(200, {"symbol": p["symbol"], "leverage": int(p["leverage"]),
                                   "maxNotionalValue": "1000000"})
        if path == "/fapi/v3/positionRisk":
            return self.json(200, [{"symbol": s, "positionSide": "BOTH", "positionAmt": str(q),
                                    "markPrice": str(PRICE.get(s, 1)),
                                    "liquidationPrice": self.liq.get(s, "0")}
                                   for s, q in self.pos.items() if q])
        if path == "/fapi/v3/account":
            return self.json(200, {"totalMarginBalance": self.equity, "totalWalletBalance": self.equity,
                                   "totalMaintMargin": "10"})
        if path == "/fapi/v1/order" and m == "POST":
            return self.new_order(p)
        if path == "/fapi/v1/order" and m == "GET":
            o = self.orders.get(p["origClientOrderId"])
            if o is None or o["symbol"] != p["symbol"]:
                return self.err(-2013, "Order does not exist.")
            return self.json(200, o)
        if path == "/fapi/v1/userTrades":
            return self.json(200, self.trades.get(int(p["orderId"]), []))
        if path == "/fapi/v1/allOpenOrders":
            return self.json(200, {"code": 200, "msg": "The operation of cancel all open order is done."})
        return self.err(-1, "no route")

    def new_order(self, p: dict[str, str], status: str = "FILLED") -> httpx.Response:
        s, qty = p["symbol"], Decimal(p["quantity"])
        sign = 1 if p["side"] == "BUY" else -1
        cur = self.pos.get(s, Decimal(0))
        if p.get("reduceOnly") == "true" and (cur == 0 or (cur > 0) == (sign > 0) or qty > abs(cur)):
            return self.err(-2022, "ReduceOnly Order is rejected.")
        price = PRICE[s] if p["type"] == "MARKET" else Decimal(p["price"])
        filled = qty if status == "FILLED" else Decimal(0)
        self.pos[s] = cur + sign * filled
        self.next_id += 1
        oid = self.next_id
        rec = {"symbol": s, "orderId": oid, "clientOrderId": p["newClientOrderId"], "side": p["side"],
               "type": p["type"], "origQty": p["quantity"], "executedQty": str(filled),
               "cumQuote": str(filled * price), "avgPrice": str(price), "status": status,
               "reduceOnly": p.get("reduceOnly") == "true", "updateTime": int(self.clock() * 1000)}
        self.orders[p["newClientOrderId"]] = rec
        if filled:
            self.trades[oid] = [{"qty": str(filled), "price": str(price),
                                 "commission": str(filled * price * Decimal("0.0005")),
                                 "commissionAsset": "USDT"}]
        return self.json(200, rec)

    def sent(self, path: str, method: str | None = None) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path == path and (method is None or r.method == method)]


def mk(live: bool = False, lev: dict[str, int] | None = None, **cfg: Any):
    clock, rates = Clock(), Rates()
    fake = FakeFutures(clock)
    events: list[tuple[str, dict[str, Any]]] = []
    b = BinanceFuturesBroker(
        BinanceFuturesConfig(**{"reconcile_max_wait_s": 0.0, "http_timeout_s": 1.0,
                                "startup_retries": 0, **cfg}),
        INSTS, rates, KEY, SECRET, live=live, leverage=LEV if lev is None else lev,
        transport=httpx.MockTransport(fake.handler), clock=clock,
        emit=lambda e, **d: events.append((e, d)))
    return b, fake, clock, rates, events


async def started(**kw: Any):
    t = mk(**kw)
    await t[0].start()
    return t


_n = 0


def order(clock: Clock, side: Side, qty: str, *, symbol: str = "BTCUSD", otype: OrderType = OrderType.MARKET,
          limit: str | None = None, reduce_only: bool = False, cid: str | None = None) -> Order:
    global _n
    _n += 1
    return Order(cid or f"f{_n}", symbol, AssetClass.CRYPTO, side, Decimal(qty), otype,
                 Decimal(limit) if limit else None, "hb", clock(), clock(), reduce_only)


def run(coro: Any) -> Any:
    return asyncio.run(coro)


# ---- config / construction -----------------------------------------------------------------
RISK = {
    "max_position_notional_per_asset": {c.value: 1000 for c in AssetClass},
    "max_position_notional_per_class": {c.value: 1000 for c in AssetClass},
    "max_total_exposure": 1000, "max_order_notional": 100, "max_daily_loss": 50,
    "symbols": {"BTCUSD": {"asset_class": "crypto", "leverage": 2}},
    "margin": {}, "leverage": {"capital": 1000, "require_broker_equity": True},
}


def app(live: bool = False) -> AppConfig:
    raw: dict[str, Any] = {"risk": RISK, "binance_futures": {}}
    if live:
        raw.update(mode="live", live_confirmed=True)
    return AppConfig.model_validate(raw)


def test_testnet_by_default_and_futures_specific_keys() -> None:
    env = {"BINANCE_FUTURES_TESTNET_API_KEY": "k", "BINANCE_FUTURES_TESTNET_API_SECRET": "s",
           "BINANCE_FUTURES_API_KEY": "K", "BINANCE_FUTURES_API_SECRET": "S"}
    insts = {"BTCUSD": INSTS["BTCUSD"]}
    paper = BinanceFuturesBroker.from_config(app(), insts, Rates(), env)
    live = BinanceFuturesBroker.from_config(app(live=True), insts, Rates(), env)
    assert (paper.base_url, paper.is_live) == (TESTNET_URL, False) == ("https://demo-fapi.binance.com", False)
    assert (live.base_url, live.is_live) == (MAINNET_URL, True)
    assert paper._lev == {"BTCUSDT": 2}
    with pytest.raises(RuntimeError, match="BINANCE_FUTURES_TESTNET_API_KEY"):
        BinanceFuturesBroker.from_config(app(), insts, Rates(), {"BINANCE_TESTNET_API_KEY": "k",
                                                                  "BINANCE_TESTNET_API_SECRET": "s"})
    assert "fut-key" not in repr(mk()[0]) and "secret" not in repr(mk()[0])


def test_example_config_maps_btcusd_to_btcusdt_perp() -> None:
    a = load_config(Path(__file__).parents[2] / "config" / "fluyt.futures.example.yaml", env={})
    b = BinanceFuturesBroker.from_config(a, None, Rates(), {"BINANCE_FUTURES_TESTNET_API_KEY": "k",
                                                            "BINANCE_FUTURES_TESTNET_API_SECRET": "s"})
    assert b._inst["BTCUSD"].venue_symbol == "BTCUSDT" and b._lev == {"BTCUSDT": 2, "ETHUSDT": 2}
    assert a.risk.short_allowed("BTCUSD")


def test_leverage_must_be_set_and_within_adapter_cap() -> None:
    with pytest.raises(ValueError, match="risk.symbols.ETHUSD.leverage"):
        mk(lev={"BTCUSD": 2})
    with pytest.raises(ValueError, match="outside 1..3"):
        mk(lev={"BTCUSD": 5, "ETHUSD": 2})


def test_perp_instrument_without_leverage_rejected_by_config() -> None:
    raw: dict[str, Any] = {"risk": {**RISK, "symbols": {"BTCUSD": {"asset_class": "crypto"}}},
                           "instruments": {"BTCUSD": {"venue": "binance_futures", "venue_symbol": "BTCUSDT",
                                                      "base_asset": "BTC", "quote_ccy": "USDT"}},
                           "feeds": {"fx": {"USDT": {"fixed_rate": 1}}}}
    with pytest.raises(ValueError, match="perpetual: set risk.symbols.BTCUSD.leverage"):
        AppConfig.model_validate(raw)


# ---- start ---------------------------------------------------------------------------------
def test_start_sets_isolated_margin_and_leverage_and_seeds_positions() -> None:
    b, fake, *_ , events = mk()
    fake.pos["BTCUSDT"] = Decimal("-0.010")
    run(b.start())
    assert fake.margin_type == {"BTCUSDT": "ISOLATED", "ETHUSDT": "ISOLATED"}
    assert fake.leverage == {"BTCUSDT": 2, "ETHUSDT": 2}
    assert b._pos["BTCUSDT"] == Decimal("-0.010")
    assert b._rules["BTCUSDT"].min_notional == Decimal(100)
    assert any(e == "binance_futures_started" for e, _ in events)
    for r in fake.requests:  # every request after /time is signed; keys only in the header
        q = dict(parse_qsl(r.content.decode() if r.method == "POST" else r.url.query.decode()))
        assert SECRET not in str(r.url) and SECRET not in r.content.decode()
        if "signature" in q:
            payload = (r.content.decode() if r.method == "POST" else r.url.query.decode()).rsplit("&signature=", 1)[0]
            assert q["signature"] == hmac.new(SECRET.encode(), payload.encode(), hashlib.sha256).hexdigest()
            assert r.headers["X-MBX-APIKEY"] == KEY


def test_start_already_isolated_is_fine() -> None:
    b, fake, *_ = mk()
    fake.margin_type = {"BTCUSDT": "ISOLATED", "ETHUSDT": "ISOLATED"}
    run(b.start())
    assert b._started


@pytest.mark.parametrize("attr,msg", [("dual", "Hedge Mode"), ("multi", "Multi-Assets")])
def test_start_refuses_wrong_account_mode(attr: str, msg: str) -> None:
    b, fake, *_ = mk()
    setattr(fake, attr, True)
    with pytest.raises(RuntimeError, match=msg):
        run(b.start())
    assert not b._started and not fake.sent("/fapi/v1/marginType")


def test_start_refuses_non_perpetual_and_cross_margin_position() -> None:
    b, fake, *_ = mk()
    fake.contract = "CURRENT_QUARTER"
    with pytest.raises(RuntimeError, match="not a perpetual"):
        run(b.start())
    b, fake, *_ = mk()
    fake.script[("POST", "/fapi/v1/marginType")] = [fake.err(-4048, "Margin type cannot be changed if there exists position.")]
    with pytest.raises(RuntimeError, match="cannot set ISOLATED"):
        run(b.start())
    assert not b._started


def test_not_started_refuses_orders() -> None:
    b, fake, clock, *_ = mk()
    with pytest.raises(BrokerError, match="not started"):
        run(b.submit_order(order(clock, Side.SELL, "0.01")))
    assert not fake.sent("/fapi/v1/order")


# ---- orders: shorts, reduceOnly, rounding --------------------------------------------------
def test_sell_from_flat_opens_short_without_reduce_only() -> None:
    async def go():
        b, fake, clock, rates, _ = await started()
        f = await b.submit_order(order(clock, Side.SELL, "0.0109"))
        p = fake.params(fake.sent("/fapi/v1/order", "POST")[-1])
        assert p["quantity"] == "0.01" and p["side"] == "SELL" and p["type"] == "MARKET"
        assert "reduceOnly" not in p and p["newOrderRespType"] == "RESULT"
        assert f.side is Side.SELL and f.qty == Decimal("0.010")
        assert f.price == Decimal(100_000) * Decimal("0.999")  # USDT -> USD
        assert f.fee == Decimal("0.5") * Decimal("0.999")  # from userTrades
        assert await b.get_positions() == {"BTCUSD": Decimal("-0.010"), "ETHUSD": Decimal(0)}
    run(go())


def test_buy_back_short_is_reduce_only_and_flip_is_not() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        await b.submit_order(order(clock, Side.SELL, "0.02"))
        await b.submit_order(order(clock, Side.BUY, "0.01"))
        assert fake.params(fake.sent("/fapi/v1/order", "POST")[-1])["reduceOnly"] == "true"
        await b.submit_order(order(clock, Side.BUY, "0.03"))  # -0.01 -> +0.02: a flip
        assert "reduceOnly" not in fake.params(fake.sent("/fapi/v1/order", "POST")[-1])
        assert fake.pos["BTCUSDT"] == Decimal("0.02")
    run(go())


def test_reduce_only_order_never_opens_after_exchange_closed_position() -> None:
    """The bot thinks it is long, but the exchange already closed it (e.g. liquidation)."""
    async def go():
        b, fake, clock, *_ = await started()
        await b.submit_order(order(clock, Side.BUY, "0.02"))
        fake.pos["BTCUSDT"] = Decimal(0)  # liquidated at the exchange
        await b.get_positions()  # reconciler read refreshes the adapter's view to flat
        with pytest.raises(BrokerError, match="-2022"):
            await b.submit_order(order(clock, Side.SELL, "0.02", reduce_only=True))
        assert fake.pos["BTCUSDT"] == 0  # no accidental short
    run(go())


def test_view_not_refreshed_while_an_order_is_in_flight() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        b._inflight = 1
        fake.pos["BTCUSDT"] = Decimal("0.5")
        await b.get_positions()
        assert b._pos["BTCUSDT"] == 0
        b._inflight = 0
        await b.get_positions()
        assert b._pos["BTCUSDT"] == Decimal("0.5")
    run(go())


def test_qty_below_min_or_above_market_cap_never_sent() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        with pytest.raises(BrokerError, match="below Binance minimum"):
            await b.submit_order(order(clock, Side.BUY, "0.0009"))
        with pytest.raises(BrokerError, match="above Binance maximum"):
            await b.submit_order(order(clock, Side.BUY, "121"))
        assert not fake.sent("/fapi/v1/order")
    run(go())


def test_limit_ioc_price_rounding_and_min_notional() -> None:
    async def go():
        b, fake, clock, rates, _ = await started()
        rates.r["USDT"] = Decimal(1)
        await b.submit_order(order(clock, Side.SELL, "0.01", otype=OrderType.LIMIT, limit="99999.97"))
        p = fake.params(fake.sent("/fapi/v1/order", "POST")[-1])
        assert (p["type"], p["timeInForce"], p["price"]) == ("LIMIT", "IOC", "100000")  # sell rounds up
        with pytest.raises(BrokerError, match="below Binance minimum 100"):
            await b.submit_order(order(clock, Side.SELL, "0.001", otype=OrderType.LIMIT, limit="99999"))
        # reduceOnly exits are exempt from MIN_NOTIONAL
        await b.submit_order(order(clock, Side.BUY, "0.001", otype=OrderType.LIMIT, limit="100000"))
        assert fake.params(fake.sent("/fapi/v1/order", "POST")[-1])["reduceOnly"] == "true"
    run(go())


def test_same_client_order_id_never_sent_twice() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        await b.submit_order(order(clock, Side.BUY, "0.01", cid="dup-1"))
        with pytest.raises(BrokerError, match="already sent"):
            await b.submit_order(order(clock, Side.BUY, "0.01", cid="dup-1"))
        assert len(fake.sent("/fapi/v1/order", "POST")) == 1
    run(go())


# ---- errors and reconcile ------------------------------------------------------------------
def test_margin_insufficient_is_definitive_reject() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        fake.script[("POST", "/fapi/v1/order")] = [fake.err(-2019, "Margin is insufficient.")]
        with pytest.raises(BrokerError, match="-2019") as e:
            await b.submit_order(order(clock, Side.BUY, "0.01"))
        assert not isinstance(e.value, TransientBrokerError)
    run(go())


def test_rate_limited_is_transient_and_may_be_retried_with_same_id() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        fake.script[("POST", "/fapi/v1/order")] = [httpx.Response(429, json={"code": -1003},
                                                                  headers={"Retry-After": "0"})]
        o = order(clock, Side.BUY, "0.01")
        with pytest.raises(TransientBrokerError):
            await b.submit_order(o)
        assert (await b.submit_order(o)).qty == Decimal("0.010")
    run(go())


def test_5xx_is_unknown_then_get_order_finds_the_fill() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        o = order(clock, Side.SELL, "0.01")

        def accept_then_500(req: httpx.Request) -> httpx.Response:
            fake.new_order(fake.params(req))
            return httpx.Response(502)
        fake.script[("POST", "/fapi/v1/order")] = [accept_then_500]
        with pytest.raises(BinanceUnknownStatus):
            await b.submit_order(o)
        f = await b.get_order(o.client_order_id)
        assert f is not None and f.side is Side.SELL and f.qty == Decimal("0.010")
        assert b._pos["BTCUSDT"] == Decimal("-0.010")
        assert await b.get_order(o.client_order_id) is not None
        assert b._pos["BTCUSDT"] == Decimal("-0.010")  # applied once
    run(go())


def test_market_order_still_new_is_unknown() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        fake.script[("POST", "/fapi/v1/order")] = [lambda r: fake.new_order(fake.params(r), status="NEW")]
        with pytest.raises(BinanceUnknownStatus, match="still NEW"):
            await b.submit_order(order(clock, Side.BUY, "0.01"))
    run(go())


def test_expired_with_nothing_filled() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        o = order(clock, Side.BUY, "0.01", otype=OrderType.LIMIT, limit="90000")
        fake.script[("POST", "/fapi/v1/order")] = [lambda r: fake.new_order(fake.params(r), status="EXPIRED")]
        with pytest.raises(BrokerError, match="nothing filled"):
            await b.submit_order(o)
        with pytest.raises(BinanceOrderClosedUnfilled):
            await b.get_order(o.client_order_id)
    run(go())


def test_fee_estimated_when_trades_unreadable() -> None:
    async def go():
        b, fake, clock, rates, events = await started()
        rates.r["USDT"] = Decimal(1)
        fake.script[("GET", "/fapi/v1/userTrades")] = [httpx.Response(503)]
        f = await b.submit_order(order(clock, Side.BUY, "0.01"))
        assert f.fee == Decimal("0.5")  # 1,000 notional x 0.05%
        assert any(e == "binance_futures_fee_estimated" for e, _ in events)
    run(go())


def test_no_fx_rate_after_fill_fails_closed() -> None:
    async def go():
        b, fake, clock, rates, _ = await started()
        del rates.r["USDT"]
        with pytest.raises(BinanceUnknownStatus, match="no USDT->base rate"):
            await b.submit_order(order(clock, Side.BUY, "0.01"))
    run(go())


def test_cancel_all_per_symbol() -> None:
    async def go():
        b, fake, *_ = await started()
        await b.cancel_all()
        assert sorted(fake.params(r)["symbol"] for r in fake.sent("/fapi/v1/allOpenOrders")) == ["BTCUSDT", "ETHUSDT"]
    run(go())


# ---- margin state --------------------------------------------------------------------------
def test_account_and_liquidation_in_base_currency() -> None:
    async def go():
        b, fake, clock, *_ = await started()
        fake.pos["BTCUSDT"] = Decimal("-0.02")
        fake.liq["BTCUSDT"] = "150000"
        a = await b.get_account()
        assert a.equity == Decimal("10000") * Decimal("0.999") and a.ts == clock()
        assert a.margin_level_pct == Decimal(100_000) and a.stop_out_level_pct == 100  # 10000 / 10 x 100
        assert await b.get_liquidation_prices() == {"BTCUSD": Decimal("150000") * Decimal("0.999")}
        assert b._pos["BTCUSDT"] == Decimal("-0.02")
    run(go())


def test_account_without_fx_is_transient() -> None:
    async def go():
        b, fake, clock, rates, _ = await started()
        del rates.r["USDT"]
        with pytest.raises(TransientBrokerError, match="USDT"):
            await b.get_account()
    run(go())
