from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl

import httpx
import pytest

from fluyt.brokers.binance import (
    MAINNET_URL, TESTNET_URL, BinanceApiError, BinanceBroker, BinanceConfig,
    BinanceOrderClosedUnfilled, BinanceUnknownStatus,
)
from fluyt.config import AppConfig, load_config
from fluyt.execution import ExecStatus
from fluyt.execution.broker import BrokerError, BrokerOrderNotFound, TransientBrokerError
from fluyt.models import AssetClass, Order, OrderType, Side
from tests.execution.conftest import Harness

KEY, SECRET = "test-key-AAAA", "test-secret-BBBB"
T0 = 1_800_000_000.0
SERVER_OFFSET_MS = 1500


@dataclass(frozen=True)
class Inst:
    venue: str
    venue_symbol: str
    base_asset: str
    quote_ccy: str


INSTS = {
    "BTCUSD": Inst("binance", "BTCUSDT", "BTC", "USDT"),
    "ETHUSD": Inst("binance", "ETHUSDT", "ETH", "USDT"),
    "AAPL": Inst("ibkr", "AAPL", "AAPL", "USD"),
}


class Rates:
    def __init__(self) -> None:
        self.r: dict[str, Decimal] = {"USDT": Decimal("0.999"), "BNB": Decimal("600")}

    def __call__(self, ccy: str, amount: Decimal) -> Decimal | None:
        rate = self.r.get(ccy)
        return None if rate is None else amount * rate


class Clock:
    def __init__(self) -> None:
        self.t = T0

    def __call__(self) -> float:
        return self.t


def sym_info(s: str) -> dict[str, Any]:
    return {"symbol": s, "status": "TRADING", "filters": [
        {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "1000000", "tickSize": "0.01"},
        {"filterType": "LOT_SIZE", "minQty": "0.00001", "maxQty": "9000", "stepSize": "0.00001"},
        {"filterType": "MARKET_LOT_SIZE", "minQty": "0", "maxQty": "100", "stepSize": "0"},
        {"filterType": "NOTIONAL", "minNotional": "5", "applyMinToMarket": True},
    ]}


class FakeBinance:
    """Mock Binance REST. `script` maps (method, path) to a list of responses or exceptions."""

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.requests: list[httpx.Request] = []
        self.script: dict[tuple[str, str], list[Any]] = {}
        self.orders: dict[str, dict[str, Any]] = {}  # cid -> order record
        self.headers: dict[str, str] = {"X-MBX-USED-WEIGHT-1M": "10"}
        self.order_limit = 100
        self.balances: dict[str, tuple[str, str]] = {"BTC": ("1", "0"), "USDT": ("10000", "0")}

    def params(self, req: httpx.Request) -> dict[str, str]:
        raw = req.content.decode() if req.method == "POST" else req.url.query.decode()
        return dict(parse_qsl(raw))

    def json(self, status: int, body: Any, headers: dict[str, str] | None = None) -> httpx.Response:
        return httpx.Response(status, json=body, headers={**self.headers, **(headers or {})})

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

    def default(self, req: httpx.Request) -> httpx.Response:
        p, path = self.params(req), req.url.path
        if path == "/api/v3/time":
            return self.json(200, {"serverTime": int(self.clock() * 1000) + SERVER_OFFSET_MS})
        if path == "/api/v3/exchangeInfo":
            syms = json.loads(p["symbols"])
            return self.json(200, {"rateLimits": [
                {"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1, "limit": 6000},
                {"rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10,
                 "limit": self.order_limit},
                {"rateLimitType": "RAW_REQUESTS", "interval": "MINUTE", "intervalNum": 5, "limit": 61000},
            ], "symbols": [sym_info(s) for s in syms]})
        if path == "/api/v3/order" and req.method == "POST":
            return self.json(200, self.fill_response(p), {"X-MBX-ORDER-COUNT-10S": "1"})
        if path == "/api/v3/order" and req.method == "GET":
            o = self.orders.get(p["origClientOrderId"])
            if o is None or o["symbol"] != p["symbol"]:
                return self.json(400, {"code": -2013, "msg": "Order does not exist."})
            return self.json(200, o)
        if path == "/api/v3/myTrades":
            return self.json(200, [
                {"price": "100", "qty": "0.5", "commission": "0.05", "commissionAsset": "USDT"},
                {"price": "102", "qty": "0.5", "commission": "0.0005", "commissionAsset": "BTC"},
            ])
        if path == "/api/v3/openOrders":
            return self.json(400, {"code": -2011, "msg": "Unknown order sent."})
        if path == "/api/v3/account":
            return self.json(200, {"balances": [{"asset": a, "free": f, "locked": lk}
                                                for a, (f, lk) in self.balances.items()]})
        return self.json(404, {"code": -1, "msg": "no route"})

    def fill_response(self, p: dict[str, str], executed: str | None = None,
                      status: str = "FILLED") -> dict[str, Any]:
        qty = executed if executed is not None else p["quantity"]
        d = Decimal(qty)
        rec = {"symbol": p["symbol"], "orderId": 42, "clientOrderId": p["newClientOrderId"],
               "transactTime": int(self.clock() * 1000), "updateTime": int(self.clock() * 1000),
               "origQty": p["quantity"], "executedQty": qty, "cummulativeQuoteQty": str(d * 101),
               "status": status, "side": p["side"], "type": p["type"],
               "fills": [{"price": "100", "qty": str(d / 2), "commission": "0.05",
                          "commissionAsset": "USDT"},
                         {"price": "102", "qty": str(d / 2), "commission": "0.0005",
                          "commissionAsset": "BTC"}] if d > 0 else []}
        self.orders[p["newClientOrderId"]] = rec
        return rec

    def sent(self, path: str, method: str | None = None) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path == path and (method is None or r.method == method)]


def mk_broker(live: bool = False, **cfg: Any) -> tuple[BinanceBroker, FakeBinance, Clock, Rates]:
    clock, rates = Clock(), Rates()
    fake = FakeBinance(clock)
    base = dict(reconcile_max_wait_s=0.0, http_timeout_s=1.0)
    base.update(cfg)
    b = BinanceBroker(BinanceConfig(**base), INSTS, rates, KEY, SECRET, live=live,
                      transport=httpx.MockTransport(fake.handler), clock=clock)
    return b, fake, clock, rates


_n = 0


def order(clock: Clock, *, cid: str | None = None, symbol: str = "BTCUSD", side: Side = Side.BUY,
          qty: str = "1", otype: OrderType = OrderType.MARKET, limit: str | None = None) -> Order:
    global _n
    _n += 1
    return Order(cid or f"c{_n}", symbol, AssetClass.CRYPTO, side, Decimal(qty), otype,
                 Decimal(limit) if limit else None, "s", clock(), clock())


def run(coro: Any) -> Any:
    return asyncio.run(coro)


async def started(**kw: Any) -> tuple[BinanceBroker, FakeBinance, Clock, Rates]:
    b, fake, clock, rates = mk_broker(**kw)
    await b.start()
    return b, fake, clock, rates


# ---- construction / config / secrets -------------------------------------------------------
RISK = {
    "max_position_notional_per_asset": {c.value: 1000 for c in AssetClass},
    "max_position_notional_per_class": {c.value: 1000 for c in AssetClass},
    "max_total_exposure": 1000, "max_order_notional": 100, "max_daily_loss": 50,
    "symbols": {"BTCUSD": {"asset_class": "crypto"}},
}


def app(live: bool = False, **binance: Any) -> AppConfig:
    raw: dict[str, Any] = {"risk": RISK, "binance": binance}
    if live:
        raw.update(mode="live", live_confirmed=True)
    return AppConfig.model_validate(raw)


def test_testnet_by_default_mainnet_only_when_live() -> None:
    env = {"BINANCE_TESTNET_API_KEY": "k", "BINANCE_TESTNET_API_SECRET": "s",
           "BINANCE_API_KEY": "K", "BINANCE_API_SECRET": "S"}
    paper = BinanceBroker.from_config(app(), INSTS, Rates(), env)
    live = BinanceBroker.from_config(app(live=True), INSTS, Rates(), env)
    assert (paper.base_url, paper.is_live) == (TESTNET_URL, False)
    assert (live.base_url, live.is_live) == (MAINNET_URL, True)


def test_from_config_uses_shared_instruments_map() -> None:
    a = load_config(Path(__file__).parents[2] / "config" / "fluyt.example.yaml", env={})
    b = BinanceBroker.from_config(a, None, Rates(), {"BINANCE_TESTNET_API_KEY": "k",
                                                     "BINANCE_TESTNET_API_SECRET": "s"})
    assert b._inst["BTCUSD"].venue_symbol == "BTCUSDT"


def test_keys_come_from_network_specific_env_vars() -> None:
    with pytest.raises(RuntimeError, match="BINANCE_TESTNET_API_KEY"):
        BinanceBroker.from_config(app(), INSTS, Rates(), {"BINANCE_API_KEY": "K", "BINANCE_API_SECRET": "S"})
    with pytest.raises(RuntimeError, match="BINANCE_API_KEY") as e:
        BinanceBroker.from_config(app(live=True), INSTS, Rates(),
                                  {"BINANCE_TESTNET_API_KEY": "k", "BINANCE_TESTNET_API_SECRET": "s"})
    assert "k" not in str(e.value).replace("KEY", "")  # names only, never values


def test_missing_binance_section_and_timeout_validation() -> None:
    with pytest.raises(RuntimeError, match="binance"):
        BinanceBroker.from_config(AppConfig.model_validate({"risk": RISK}), INSTS, Rates(), {})
    with pytest.raises(ValueError, match="http_timeout_s"):
        app(http_timeout_s=10)


def test_secret_never_in_repr() -> None:
    b, *_ = mk_broker()
    assert SECRET not in repr(b) and SECRET not in repr(vars(b) if hasattr(b, "__dict__") else b)
    assert SECRET not in repr(b._secret) and KEY not in repr(b)


def test_needs_a_binance_instrument() -> None:
    with pytest.raises(ValueError):
        BinanceBroker(BinanceConfig(), {"AAPL": INSTS["AAPL"]}, Rates(), KEY, SECRET, live=False)


# ---- start ---------------------------------------------------------------------------------
def test_start_syncs_time_and_loads_rules() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        assert abs(b._offset_ms - SERVER_OFFSET_MS) < 1
        assert set(b._rules) == {"BTCUSDT", "ETHUSDT"}
        assert {x.header for x in b._limiters} == {"x-mbx-used-weight-1m", "x-mbx-order-count-10s"}
        await b.close()
    run(go())


def test_start_fails_closed_on_unlisted_symbol() -> None:
    async def go() -> None:
        b, fake, *_ = mk_broker()
        fake.script[("GET", "/api/v3/exchangeInfo")] = [
            lambda r: fake.json(200, {"rateLimits": [], "symbols": [sym_info("BTCUSDT")]})]
        with pytest.raises(RuntimeError, match="ETHUSDT"):
            await b.start()
        with pytest.raises(BrokerError, match="not started"):
            await b.submit_order(order(Clock()))
        assert not fake.sent("/api/v3/order")
    run(go())


# ---- submit: request ---------------------------------------------------------------------
def test_market_order_signed_request_and_fill() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        o = order(clock, qty="1.234567")
        f = await b.submit_order(o)
        req = fake.sent("/api/v3/order", "POST")[0]
        assert req.headers["X-MBX-APIKEY"] == KEY
        body = req.content.decode()
        payload, sig = body.rsplit("&signature=", 1)
        assert sig == hmac.new(SECRET.encode(), payload.encode(), hashlib.sha256).hexdigest()
        p = dict(parse_qsl(payload))
        assert p["symbol"] == "BTCUSDT" and p["side"] == "BUY" and p["type"] == "MARKET"
        assert p["newClientOrderId"] == o.client_order_id and p["newOrderRespType"] == "FULL"
        assert p["quantity"] == "1.23456"  # rounded DOWN to step
        assert p["recvWindow"] == "3000"
        assert abs(int(p["timestamp"]) - (T0 * 1000 + SERVER_OFFSET_MS)) < 5
        assert SECRET not in body
        # avg = 101 USDT, *0.999 -> base. fee: 0.05 USDT + 0.0005 BTC*102 = 0.101 USDT
        assert f.qty == Decimal("1.23456") and f.price == Decimal("101") * Decimal("0.999")
        assert f.fee == Decimal("0.101") * Decimal("0.999")
        assert f.symbol == "BTCUSD" and f.client_order_id == o.client_order_id
        await b.close()
    run(go())


def test_limit_order_is_ioc_and_price_rounds_passive() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        await b.submit_order(order(clock, otype=OrderType.LIMIT, limit="100.019"))
        await b.submit_order(order(clock, side=Side.SELL, otype=OrderType.LIMIT, limit="100.011"))
        buy, sell = (fake.params(r) for r in fake.sent("/api/v3/order", "POST"))
        # limits are in base ccy (USD); USDT is worth 0.999 USD, so 100.019 USD = 100.1191 USDT
        assert buy["timeInForce"] == "IOC" and buy["type"] == "LIMIT" and buy["price"] == "100.11"
        assert sell["price"] == "100.12"  # 100.011 / 0.999 = 100.1111, rounded up (passive)
        await b.close()
    run(go())


def test_limit_price_converted_to_quote_ccy_at_current_rate() -> None:
    async def go() -> None:
        b, fake, clock, rates = await started()
        rates.r["USDT"] = Decimal("1.01")  # USDT above peg: fewer USDT per USD
        await b.submit_order(order(clock, otype=OrderType.LIMIT, limit="101"))
        rates.r["USDT"] = Decimal("1")
        await b.submit_order(order(clock, otype=OrderType.LIMIT, limit="101"))
        p1, p2 = (fake.params(r)["price"] for r in fake.sent("/api/v3/order", "POST"))
        assert (p1, p2) == ("100", "101")
        await b.close()
    run(go())


@pytest.mark.parametrize("rate", [None, Decimal("0"), Decimal("-1"), Decimal("NaN")])
def test_limit_order_without_fx_rate_is_rejected_unsent(rate: Decimal | None) -> None:
    async def go() -> None:
        b, fake, clock, rates = await started()
        if rate is None:
            del rates.r["USDT"]
        else:
            rates.r["USDT"] = rate
        o = order(clock, otype=OrderType.LIMIT, limit="100")
        with pytest.raises(BrokerError, match="rate") as e:
            await b.submit_order(o)
        assert not isinstance(e.value, TransientBrokerError)  # executor releases the reservation
        assert not fake.sent("/api/v3/order")
        await b.close()
    run(go())


def test_limit_reject_for_fx_releases_reservation_in_executor(tmp_path: Path) -> None:
    async def go() -> None:
        b, fake, clock, rates = await started()
        del rates.r["USDT"]
        h = _exec_harness(tmp_path, b, clock)

        async def body(h: Harness) -> None:
            o = Order("fxrej1", "BTCUSD", AssetClass.CRYPTO, Side.BUY, Decimal("0.5"),
                      OrderType.LIMIT, Decimal("100"), "s", h.clock(), h.clock())
            rep = await h.ex.submit(o)
            assert rep.status is ExecStatus.REJECTED and len(h.gate.released) == 1
            assert not h.kill.is_tripped and not fake.sent("/api/v3/order")
        await h.run(body)
        await b.close()
    run(go())


@pytest.mark.parametrize("kw,match", [
    (dict(qty="0.000001"), "below Binance minimum"),
    (dict(qty="200"), "above Binance maximum"),  # MARKET_LOT_SIZE maxQty 100
    (dict(otype=OrderType.LIMIT, limit="1", qty="1"), "notional"),
    (dict(cid="bad id with spaces"), "invalid"),
    (dict(cid="x" * 37), "invalid"),
    (dict(symbol="AAPL"), "not mapped"),
    (dict(otype=OrderType.LIMIT), "limit_price"),
])
def test_local_rejects_never_reach_binance(kw: dict[str, Any], match: str) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        with pytest.raises(BrokerError, match=match) as e:
            await b.submit_order(order(clock, **kw))
        assert not isinstance(e.value, TransientBrokerError)
        assert not fake.sent("/api/v3/order")
        await b.close()
    run(go())


def test_client_order_id_never_sent_twice() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        o = order(clock)
        await b.submit_order(o)
        with pytest.raises(BrokerError, match="already sent"):
            await b.submit_order(o)
        assert len(fake.sent("/api/v3/order", "POST")) == 1
        await b.close()
    run(go())


# ---- submit: outcomes --------------------------------------------------------------------
def test_partial_and_unfilled_ioc() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: fake.json(200, fake.fill_response(fake.params(r), "0.4", "EXPIRED")),
            lambda r: fake.json(200, fake.fill_response(fake.params(r), "0", "EXPIRED"))]
        f = await b.submit_order(order(clock))
        assert f.qty == Decimal("0.4")
        with pytest.raises(BrokerError, match="nothing filled") as e:
            await b.submit_order(order(clock))
        assert not isinstance(e.value, TransientBrokerError)
        await b.close()
    run(go())


@pytest.mark.parametrize("resp", [
    lambda f: f.json(500, {"code": -1000, "msg": "internal"}),
    lambda f: f.json(503, {}),
    lambda f: f.json(400, {"code": -1007, "msg": "Timeout waiting for response from backend server."}),
    lambda f: httpx.Response(200, content=b"not json"),
    lambda f: f.json(200, {"clientOrderId": "someone-else", "status": "FILLED"}),
    lambda f: f.json(200, {**{"status": "NEW", "executedQty": "0"}, "clientOrderId": None}),
])
def test_ambiguous_outcomes_are_unknown_not_broker_errors(resp: Any) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [lambda r: resp(fake)]
        with pytest.raises(BinanceUnknownStatus):
            await b.submit_order(order(clock))
        assert not issubclass(BinanceUnknownStatus, BrokerError)
        await b.close()
    run(go())


def test_working_status_on_submit_is_unknown() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: fake.json(200, fake.fill_response(fake.params(r), "0", "NEW"))]
        with pytest.raises(BinanceUnknownStatus, match="NEW"):
            await b.submit_order(order(clock))
        await b.close()
    run(go())


@pytest.mark.parametrize("exc", [httpx.ReadTimeout("x"), httpx.WriteTimeout("x"),
                                 httpx.RemoteProtocolError("x"), httpx.ReadError("x")])
def test_sent_but_no_answer_is_unknown(exc: Exception) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [exc]
        o = order(clock)
        with pytest.raises(BinanceUnknownStatus):
            await b.submit_order(o)
        with pytest.raises(BrokerError, match="already sent"):  # may exist: never resend
            await b.submit_order(o)
        await b.close()
    run(go())


@pytest.mark.parametrize("exc", [httpx.ConnectError("x"), httpx.ConnectTimeout("x"),
                                 httpx.PoolTimeout("x")])
def test_not_sent_is_transient_and_retryable_with_same_id(exc: Exception) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [exc]
        o = order(clock)
        with pytest.raises(TransientBrokerError):
            await b.submit_order(o)
        assert (await b.submit_order(o)).qty == o.qty
        await b.close()
    run(go())


def test_definitive_reject_is_broker_error() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: fake.json(400, {"code": -2010, "msg": "Account has insufficient balance."})]
        with pytest.raises(BinanceApiError, match="insufficient") as e:
            await b.submit_order(order(clock))
        assert e.value.code == -2010 and not isinstance(e.value, TransientBrokerError)
        await b.close()
    run(go())


def test_429_backs_off_without_calling_binance() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: fake.json(429, {"code": -1003, "msg": "Too many"}, {"Retry-After": "30"})]
        with pytest.raises(TransientBrokerError, match="429"):
            await b.submit_order(order(clock))
        n = len(fake.requests)
        with pytest.raises(TransientBrokerError, match="blocked"):
            await b.submit_order(order(clock))
        assert len(fake.requests) == n
        clock.t += 31
        await b.submit_order(order(clock))
        await b.close()
    run(go())


def test_418_ban_is_respected() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: fake.json(418, {"code": -1003, "msg": "banned"}, {"Retry-After": "120"})]
        with pytest.raises(TransientBrokerError):
            await b.submit_order(order(clock))
        clock.t += 60
        with pytest.raises(TransientBrokerError, match="blocked"):
            await b.get_order("whatever")
        await b.close()
    run(go())


def test_weight_headroom_refuses_before_sending() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.headers["X-MBX-USED-WEIGHT-1M"] = "4800"  # 80% of 6000
        await b.submit_order(order(clock))  # response records the usage
        n = len(fake.requests)
        with pytest.raises(TransientBrokerError, match="headroom"):
            await b.submit_order(order(clock))
        assert len(fake.requests) == n
        clock.t += 60  # next minute window
        fake.headers["X-MBX-USED-WEIGHT-1M"] = "1"
        await b.submit_order(order(clock))
        await b.close()
    run(go())


def test_order_count_headroom() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: fake.json(200, fake.fill_response(fake.params(r)), {"X-MBX-ORDER-COUNT-10S": "80"})]
        await b.submit_order(order(clock))
        with pytest.raises(TransientBrokerError, match="order-count"):
            await b.submit_order(order(clock))
        await b.get_order(next(iter(fake.orders)))  # reads are not order-limited
        await b.close()
    run(go())


def test_timestamp_error_is_transient_and_resyncs() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        times = len(fake.sent("/api/v3/time"))
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: fake.json(400, {"code": -1021, "msg": "Timestamp outside recvWindow"})]
        o = order(clock)
        with pytest.raises(TransientBrokerError):
            await b.submit_order(o)
        await b.submit_order(o)  # same id is fine: first was rejected
        assert len(fake.sent("/api/v3/time")) == times + 1
        await b.close()
    run(go())


def test_fx_missing_after_fill_fails_closed() -> None:
    async def go() -> None:
        b, fake, clock, rates = await started()
        del rates.r["USDT"]
        with pytest.raises(BinanceUnknownStatus, match="rate"):
            await b.submit_order(order(clock))
        await b.close()
    run(go())


def test_bnb_fee_converted_and_unpriced_fee_reported() -> None:
    async def go() -> None:
        events: list[tuple[str, dict[str, Any]]] = []
        b, fake, clock, rates = mk_broker()
        b._emit = lambda ev, **kw: events.append((ev, kw))
        await b.start()

        def bnb(r: httpx.Request) -> httpx.Response:
            rec = fake.fill_response(fake.params(r))
            rec["fills"] = [{"price": "101", "qty": "1", "commission": "0.001", "commissionAsset": "BNB"}]
            return fake.json(200, rec)
        fake.script[("POST", "/api/v3/order")] = [bnb, bnb]
        f = await b.submit_order(order(clock))
        assert f.fee == Decimal("0.6")
        del rates.r["BNB"]
        f = await b.submit_order(order(clock))
        assert f.fee == 0 and events[-1][0] == "binance_fee_unpriced"
        await b.close()
    run(go())


# ---- get_order -----------------------------------------------------------------------------
def test_get_order_filled_uses_trades_for_fees() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        o = order(clock)
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: (fake.fill_response(fake.params(r)), fake.json(503, {}))[1]]
        with pytest.raises(BinanceUnknownStatus):
            await b.submit_order(o)
        f = await b.get_order(o.client_order_id)
        assert f is not None and f.qty == o.qty and f.fee == Decimal("0.101") * Decimal("0.999")
        q = fake.params(fake.sent("/api/v3/order", "GET")[0])
        assert q["symbol"] == "BTCUSDT" and q["origClientOrderId"] == o.client_order_id
        assert "signature" in q
        await b.close()
    run(go())


def test_get_order_closed_unfilled_releases() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        o = order(clock)
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: (fake.fill_response(fake.params(r), "0", "EXPIRED"), fake.json(500, {}))[1]]
        with pytest.raises(BinanceUnknownStatus):
            await b.submit_order(o)
        with pytest.raises(BinanceOrderClosedUnfilled):
            await b.get_order(o.client_order_id)
        assert issubclass(BinanceOrderClosedUnfilled, BrokerOrderNotFound)
        await b.close()
    run(go())


def test_get_order_still_working_is_transient() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        o = order(clock)
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: (fake.fill_response(fake.params(r), "0", "NEW"), fake.json(500, {}))[1]]
        with pytest.raises(BinanceUnknownStatus):
            await b.submit_order(o)
        with pytest.raises(TransientBrokerError, match="NEW"):
            await b.get_order(o.client_order_id)
        await b.close()
    run(go())


def test_not_found_is_only_believed_after_recv_window() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        o = order(clock)
        fake.script[("POST", "/api/v3/order")] = [httpx.ReadTimeout("x")]
        with pytest.raises(BinanceUnknownStatus):
            await b.submit_order(o)
        with pytest.raises(TransientBrokerError, match="recvWindow"):
            await b.get_order(o.client_order_id)
        clock.t += 3.0 + 1.0 + 0.01  # recv_window + grace
        with pytest.raises(BrokerOrderNotFound):
            await b.get_order(o.client_order_id)
        await b.close()
    run(go())


def test_not_found_wait_inside_get_order() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started(reconcile_max_wait_s=0.5)
        o = order(clock)
        fake.script[("POST", "/api/v3/order")] = [httpx.ReadTimeout("x")]
        with pytest.raises(BinanceUnknownStatus):
            await b.submit_order(o)
        # order shows up on the 2nd query
        fake.script[("GET", "/api/v3/order")] = [
            lambda r: fake.json(400, {"code": -2013, "msg": "Order does not exist."}),
            lambda r: fake.json(200, fake.fill_response(
                {"symbol": "BTCUSDT", "newClientOrderId": o.client_order_id, "quantity": "1",
                 "side": "BUY", "type": "MARKET"}))]
        f = await b.get_order(o.client_order_id)
        assert f is not None and len(fake.sent("/api/v3/order", "GET")) == 2
        await b.close()
    run(go())


def test_get_order_unknown_id_searches_all_symbols() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        with pytest.raises(BrokerOrderNotFound):
            await b.get_order("never-sent")
        assert {fake.params(r)["symbol"] for r in fake.sent("/api/v3/order", "GET")} == {"BTCUSDT", "ETHUSDT"}
        await b.close()
    run(go())


def test_get_order_5xx_is_transient() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        fake.script[("GET", "/api/v3/order")] = [lambda r: fake.json(502, {})]
        with pytest.raises(TransientBrokerError):
            await b.get_order("x1")
        await b.close()
    run(go())


# ---- cancel_all ----------------------------------------------------------------------------
def test_cancel_all_every_symbol_ignores_no_open_orders() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        await b.cancel_all()
        reqs = fake.sent("/api/v3/openOrders", "DELETE")
        assert {fake.params(r)["symbol"] for r in reqs} == {"BTCUSDT", "ETHUSDT"}
        fake.script[("DELETE", "/api/v3/openOrders")] = [lambda r: fake.json(500, {})]
        with pytest.raises(TransientBrokerError, match="1 symbol"):
            await b.cancel_all()
        assert len(fake.sent("/api/v3/openOrders", "DELETE")) == 4  # still tried the other symbol
        await b.close()
    run(go())


def test_get_balances_signed_and_summed() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        fake.balances = {"BTC": ("0.5", "0.25"), "USDT": ("10", "0")}
        bal = await b.get_balances()
        assert bal == {"BTC": Decimal("0.75"), "USDT": Decimal("10")}
        [req] = fake.sent("/api/v3/account", "GET")
        p = fake.params(req)
        assert "signature" in p and p["omitZeroBalances"] == "true"
        assert b.balance_asset("BTCUSD") == "BTC" and b.balance_asset("AAPL") is None
        fake.script[("GET", "/api/v3/account")] = [lambda r: fake.json(200, {"balances": [
            {"asset": "BTC", "free": "x", "locked": "0"}]})]
        with pytest.raises(TransientBrokerError):
            await b.get_balances()
        await b.close()
    run(go())


# ---- with the real executor ----------------------------------------------------------------
def _exec_harness(tmp: Path, b: BinanceBroker, clock: Clock) -> Harness:
    h = Harness(tmp, broker=b, broker_timeout_s=2.0, broker_retries=2)
    h.clock.t = clock.t
    h.prices.set("BTCUSD", "100")
    return h


def _btc(h: Harness, **kw: Any) -> Order:
    return Order(f"e{id(kw)}{len(h.gate.checked)}", "BTCUSD", AssetClass.CRYPTO, Side.BUY,
                 Decimal("0.5"), OrderType.MARKET, None, "s", h.clock(), h.clock())


def test_executor_fill_through_binance(tmp_path: Path) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        h = _exec_harness(tmp_path, b, clock)

        async def body(h: Harness) -> None:
            rep = await h.ex.submit(_btc(h))
            assert rep.status is ExecStatus.FILLED and rep.fill and rep.fill.qty == Decimal("0.5")
            assert len(h.gate.fills) == 1 and not h.kill.is_tripped
        await h.run(body)
        await b.close()
    run(go())


def test_executor_reconciles_5xx_into_fill(tmp_path: Path) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: (fake.fill_response(fake.params(r)), fake.json(503, {}))[1]]
        h = _exec_harness(tmp_path, b, clock)

        async def body(h: Harness) -> None:
            rep = await h.ex.submit(_btc(h))
            assert rep.status is ExecStatus.FILLED and len(h.gate.fills) == 1
            assert len(fake.sent("/api/v3/order", "POST")) == 1  # never resubmitted
        await h.run(body)
        await b.close()
    run(go())


def test_executor_unresolved_timeout_trips_kill_switch(tmp_path: Path) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [httpx.ReadTimeout("x")]
        h = _exec_harness(tmp_path, b, clock)

        async def body(h: Harness) -> None:
            rep = await h.ex.submit(_btc(h))  # clock frozen: recvWindow never elapses
            assert rep.status is ExecStatus.UNKNOWN and h.kill.is_tripped
            assert not h.gate.fills and not h.gate.released
        await h.run(body)
        await b.close()
    run(go())


def test_executor_reject_releases_reservation(tmp_path: Path) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("POST", "/api/v3/order")] = [
            lambda r: fake.json(400, {"code": -2010, "msg": "insufficient balance"})]
        h = _exec_harness(tmp_path, b, clock)

        async def body(h: Harness) -> None:
            rep = await h.ex.submit(_btc(h))
            assert rep.status is ExecStatus.REJECTED and len(h.gate.released) == 1
            assert not h.kill.is_tripped
        await h.run(body)
        await b.close()
    run(go())


def test_live_binance_broker_refused_by_paper_executor(tmp_path: Path) -> None:
    b, *_ = mk_broker(live=True)
    with pytest.raises(RuntimeError, match="live broker"):
        Harness(tmp_path, broker=b)
