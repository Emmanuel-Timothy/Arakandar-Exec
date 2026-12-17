from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest

from fluyt.brokers.oanda import (
    OandaApiError, OandaBroker, OandaConfig, OandaOrderClosedUnfilled, OandaUnknownStatus,
)
from fluyt.config import load_config
from fluyt.execution import ExecStatus
from fluyt.execution.broker import BrokerError, BrokerOrderNotFound, TransientBrokerError
from fluyt.models import AssetClass, Order, OrderType, Side
from fluyt.oanda import credentials
from tests.execution.conftest import Harness

TOKEN, ACCT = "tok-SECRET-123", "101-001-7-001"
A = f"/v3/accounts/{ACCT}"
T0 = 1_800_000_000.0
FX_EXAMPLE = Path(__file__).resolve().parents[2] / "config" / "fluyt.fx.example.yaml"


@dataclass(frozen=True)
class Inst:
    venue: str
    venue_symbol: str
    base_asset: str
    quote_ccy: str


INSTS = {
    "EURUSD": Inst("oanda", "EUR_USD", "EUR", "USD"),
    "XAUUSD": Inst("oanda", "XAU_USD", "XAU", "USD"),
    "BTCUSD": Inst("binance", "BTCUSDT", "BTC", "USDT"),
}
DETAILS = [
    {"name": "EUR_USD", "type": "CURRENCY", "displayPrecision": 5, "tradeUnitsPrecision": 0,
     "minimumTradeSize": "1", "maximumOrderUnits": "100000000"},
    {"name": "XAU_USD", "type": "METAL", "displayPrecision": 3, "tradeUnitsPrecision": 0,
     "minimumTradeSize": "1", "maximumOrderUnits": "5000"},
] + [{"name": n, "displayPrecision": dp, "tradeUnitsPrecision": 0, "minimumTradeSize": "1"}
     for n, dp in (("GBP_USD", 5), ("AUD_USD", 5), ("XAG_USD", 4), ("USD_JPY", 3), ("AUD_JPY", 3))]


class Clock:
    def __init__(self) -> None:
        self.t = T0

    def __call__(self) -> float:
        return self.t


def to_base(ccy: str, amount: Decimal) -> Decimal | None:
    return amount if ccy == "USD" else None


class FakeOanda:
    """Minimal v20 server. script[(method, path)] = list of responses / callables / exceptions."""

    def __init__(self) -> None:
        self.reqs: list[httpx.Request] = []
        self.script: dict[tuple[str, str], list[Any]] = {}
        self.currency = "USD"
        self.orders: dict[str, dict[str, Any]] = {}  # client id -> order
        self.txs: dict[str, dict[str, Any]] = {}
        self.pending: list[dict[str, Any]] = []
        self.n = 100

    @staticmethod
    def json(code: int, body: Any) -> httpx.Response:
        return httpx.Response(code, json=body)

    def body(self, r: httpx.Request) -> dict[str, Any]:
        return json.loads(r.content)["order"]

    def fill(self, req: dict[str, Any], price: str = "1.10000", filled: str | None = None) -> httpx.Response:
        self.n += 2
        units = filled or req["units"]
        tx = {"id": str(self.n), "type": "ORDER_FILL", "instrument": req["instrument"], "units": units,
              "time": f"{T0 + 0.5:.9f}", "commission": "0.0000", "guaranteedExecutionFee": "0.0000",
              "fullVWAP": price, "price": price,
              "tradeOpened": {"tradeID": str(self.n), "units": units, "price": price}}
        cid = req["clientExtensions"]["id"]
        self.txs[str(self.n)] = tx
        self.orders[cid] = {"id": str(self.n - 1), "state": "FILLED", "fillingTransactionID": str(self.n),
                            "clientExtensions": req["clientExtensions"]}
        out: dict[str, Any] = {"orderCreateTransaction": {"id": str(self.n - 1), "clientExtensions":
                                                          req["clientExtensions"]},
                               "orderFillTransaction": tx}
        if filled is not None:
            out["orderCancelTransaction"] = {"reason": "IOC remainder"}
        return self.json(201, out)

    def cancel(self, req: dict[str, Any], reason: str = "MARKET_HALTED") -> httpx.Response:
        cid = req["clientExtensions"]["id"]
        self.orders[cid] = {"id": "9", "state": "CANCELLED", "clientExtensions": req["clientExtensions"]}
        return self.json(201, {"orderCreateTransaction": {"clientExtensions": req["clientExtensions"]},
                               "orderCancelTransaction": {"reason": reason}})

    def handler(self, r: httpx.Request) -> httpx.Response:
        self.reqs.append(r)
        key = (r.method, r.url.path)
        if self.script.get(key):
            step = self.script[key].pop(0)
            if isinstance(step, BaseException):
                raise step
            return step(r) if callable(step) else step
        p = r.url.path
        if p == f"{A}/summary":
            return self.json(200, {"account": {"currency": self.currency, "id": ACCT, "NAV": "10000.0000",
                                               "marginUsed": "0.0000"}})
        if p == f"{A}/instruments":
            want = r.url.params["instruments"].split(",")
            return self.json(200, {"instruments": [d for d in DETAILS if d["name"] in want]})
        if p == f"{A}/orders" and r.method == "POST":
            return self.fill(self.body(r))
        if p.startswith(f"{A}/orders/@"):
            o = self.orders.get(p.split("@", 1)[1])
            return self.json(200, {"order": o}) if o else self.json(
                404, {"errorCode": "ORDER_DOESNT_EXIST", "errorMessage": "Order doesn't exist"})
        if p.startswith(f"{A}/transactions/"):
            return self.json(200, {"transaction": self.txs[p.rsplit("/", 1)[1]]})
        if p == f"{A}/pendingOrders":
            return self.json(200, {"orders": self.pending})
        if p.endswith("/cancel"):
            return self.json(200, {"orderCancelTransaction": {}})
        return self.json(404, {"errorMessage": "no route"})

    def sent(self, path: str, method: str | None = None) -> list[httpx.Request]:
        return [r for r in self.reqs if r.url.path == path and (method is None or r.method == method)]


def creds(live: bool = False):
    env = ({"OANDA_API_TOKEN": TOKEN, "OANDA_ACCOUNT_ID": ACCT} if live else
           {"OANDA_PRACTICE_API_TOKEN": TOKEN, "OANDA_PRACTICE_ACCOUNT_ID": ACCT})
    return credentials(env, live=live)


async def started(insts: dict[str, Any] | None = None, live: bool = False, **cfg: Any):
    fake, clock, events = FakeOanda(), Clock(), []
    b = OandaBroker(OandaConfig(**cfg), insts or INSTS, to_base, creds(live),
                    asset_classes={"EURUSD": AssetClass.FX, "XAUUSD": AssetClass.COMMODITY},
                    transport=httpx.MockTransport(fake.handler), clock=clock,
                    emit=lambda e, **k: events.append((e, k)))
    await b.start()
    return b, fake, clock, events


def order(sym: str = "EURUSD", side: Side = Side.BUY, qty: str = "1000", otype: OrderType = OrderType.MARKET,
          limit: str | None = None, cid: str = "s-run1-1") -> Order:
    return Order(cid, sym, AssetClass.FX, side, Decimal(qty), otype, Decimal(limit) if limit else None,
                 "strat", T0, T0)


def run(c: Any) -> None:
    asyncio.run(c)


# ---- startup --------------------------------------------------------------------------------
def test_start_practice_host_auth_and_rules() -> None:
    async def go() -> None:
        b, fake, _, events = await started()
        r = fake.reqs[0]
        assert r.url.host == "api-fxpractice.oanda.com" and r.headers["Authorization"] == f"Bearer {TOKEN}"
        assert r.headers["Accept-Datetime-Format"] == "UNIX"
        assert fake.sent(f"{A}/instruments")[0].url.params["instruments"] == "EUR_USD,XAU_USD"
        assert events[-1][0] == "oanda_started" and not b.is_live
        assert TOKEN not in repr(b) and ACCT not in repr(b)
        await b.close()
    run(go())


def test_live_host_only_with_live_credentials() -> None:
    async def go() -> None:
        b, fake, *_ = await started(live=True)
        assert fake.reqs[0].url.host == "api-fxtrade.oanda.com" and b.is_live
        await b.close()
    run(go())


@pytest.mark.parametrize("change,match", [
    ("currency", "account currency is 'EUR'"),
    ("missing", "cannot trade"),
])
def test_start_fails_closed(change: str, match: str) -> None:
    async def go() -> None:
        fake = FakeOanda()
        insts = dict(INSTS)
        if change == "currency":
            fake.currency = "EUR"
        else:
            insts["NZDUSD"] = Inst("oanda", "NZD_USD", "NZD", "USD")
        b = OandaBroker(OandaConfig(startup_retries=0), insts, to_base, creds(),
                        transport=httpx.MockTransport(fake.handler))
        with pytest.raises(RuntimeError, match=match):
            await b.start()
        with pytest.raises(BrokerError, match="not started"):
            await b.submit_order(order())
        await b.close()
    run(go())


# ---- submit ---------------------------------------------------------------------------------
def test_market_buy_body_and_fill() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        f = await b.submit_order(order(qty="1000.9"))
        body = fake.body(fake.sent(f"{A}/orders", "POST")[0])
        assert body == {"instrument": "EUR_USD", "units": "1000", "positionFill": "REDUCE_FIRST",
                        "clientExtensions": {"id": "s-run1-1", "tag": "fluyt", "comment": "strat"},
                        "type": "MARKET", "timeInForce": "FOK"}
        assert (f.qty, f.price, f.fee, f.side, f.ts) == (Decimal(1000), Decimal("1.10000"), 0, Side.BUY, T0 + 0.5)
        assert f.quote_price == Decimal("1.10000")
        await b.close()
    run(go())


def test_sell_negative_units_and_vwap_over_trade_legs() -> None:
    async def go() -> None:
        b, fake, *_ = await started()

        def resp(r: httpx.Request) -> httpx.Response:
            req = fake.body(r)
            tx = {"type": "ORDER_FILL", "units": req["units"], "time": "1800000001", "commission": "0.25",
                  "price": "9", "tradesClosed": [{"units": "200", "price": "1.2"}],
                  "tradeOpened": {"units": "-300", "price": "1.1"}}
            return fake.json(201, {"orderFillTransaction": tx})
        fake.script[("POST", f"{A}/orders")] = [resp]
        f = await b.submit_order(order(side=Side.SELL, qty="500"))
        assert fake.body(fake.sent(f"{A}/orders", "POST")[0])["units"] == "-500"
        assert f.qty == 500 and f.price == Decimal("1.14") and f.fee == Decimal("0.25") and f.side is Side.SELL
        await b.close()
    run(go())


def test_limit_ioc_price_rounded_to_passive_side() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        await b.submit_order(order(otype=OrderType.LIMIT, limit="1.1234567", cid="b1"))
        await b.submit_order(order(side=Side.SELL, otype=OrderType.LIMIT, limit="1.1234511", cid="s1"))
        buy, sell = (fake.body(r) for r in fake.sent(f"{A}/orders", "POST"))
        assert (buy["type"], buy["timeInForce"], buy["price"]) == ("LIMIT", "IOC", "1.12345")
        assert sell["price"] == "1.12346"
        await b.close()
    run(go())


def test_partial_ioc_fill_returns_filled_part() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        fake.script[("POST", f"{A}/orders")] = [lambda r: fake.fill(fake.body(r), filled="400")]
        f = await b.submit_order(order(otype=OrderType.LIMIT, limit="1.2"))
        assert f.qty == 400
        await b.close()
    run(go())


@pytest.mark.parametrize("qty,match", [("0.5", "below OANDA minimum"), ("6000", "above OANDA maximum")])
def test_units_limits_refused_before_sending(qty: str, match: str) -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        with pytest.raises(BrokerError, match=match):
            await b.submit_order(order("XAUUSD", qty=qty))
        assert not fake.sent(f"{A}/orders", "POST")
        await b.close()
    run(go())


def test_definitive_rejects_are_broker_errors() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        fake.script[("POST", f"{A}/orders")] = [
            lambda r: fake.cancel(fake.body(r), "INSUFFICIENT_MARGIN"),
            fake.json(400, {"orderRejectTransaction": {"rejectReason": "UNITS_INVALID"},
                            "errorCode": "UNITS_INVALID", "errorMessage": "bad units"}),
            fake.json(401, {"errorMessage": "Insufficient authorization"}),
        ]
        with pytest.raises(BrokerError, match="INSUFFICIENT_MARGIN"):
            await b.submit_order(order(cid="a"))
        with pytest.raises(OandaApiError, match="UNITS_INVALID"):
            await b.submit_order(order(cid="b"))
        with pytest.raises(OandaApiError, match="HTTP 401") as e:
            await b.submit_order(order(cid="c"))
        assert ACCT not in str(e.value) and TOKEN not in str(e.value)
        await b.close()
    run(go())


@pytest.mark.parametrize("step", [
    httpx.Response(503, json={}),
    httpx.ReadTimeout("x"),
    httpx.Response(400, json={"errorCode": "CLIENT_ORDER_ID_ALREADY_EXISTS"}),
    httpx.Response(201, json={"orderCreateTransaction": {}}),
    httpx.Response(201, content=b"not json"),
])
def test_maybe_accepted_is_unknown_not_broker_error(step: Any) -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        fake.script[("POST", f"{A}/orders")] = [step]
        with pytest.raises(OandaUnknownStatus):
            await b.submit_order(order())
        assert not issubclass(OandaUnknownStatus, BrokerError)
        with pytest.raises(BrokerError, match="already sent"):
            await b.submit_order(order())  # never the same id twice
        await b.close()
    run(go())


@pytest.mark.parametrize("step", [httpx.ConnectError("x"), httpx.Response(429, json={})])
def test_not_sent_is_transient_and_id_reusable(step: Any) -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        fake.script[("POST", f"{A}/orders")] = [step]
        with pytest.raises(TransientBrokerError):
            await b.submit_order(order())
        assert (await b.submit_order(order())).qty == 1000  # executor retry with the same id
        await b.close()
    run(go())


def test_local_rate_cap() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started(max_requests_per_s=3)
        clock.t += 2
        for i in range(3):
            await b.submit_order(order(cid=f"r{i}"))
        with pytest.raises(TransientBrokerError, match="rate cap"):
            await b.submit_order(order(cid="r9"))
        clock.t += 1.01
        await b.submit_order(order(cid="r9"))
        await b.close()
    run(go())


def test_jpy_quoted_fill_carries_quote_price_and_usd_price() -> None:
    async def go() -> None:
        fake, insts = FakeOanda(), {**INSTS, "AUDJPY": Inst("oanda", "AUD_JPY", "AUD", "JPY")}
        b = OandaBroker(OandaConfig(), insts, lambda c, a: a * Decimal("0.0066") if c == "JPY" else a,
                        creds(), transport=httpx.MockTransport(fake.handler))
        await b.start()
        fake.script[("POST", f"{A}/orders")] = [lambda r: fake.fill(fake.body(r), price="100.500")]
        f = await b.submit_order(order("AUDJPY", qty="1000"))
        assert f.quote_price == Decimal("100.500") and f.price == Decimal("100.500") * Decimal("0.0066")
        await b.close()
    run(go())


# ---- get_order ------------------------------------------------------------------------------
def test_get_order_paths() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started(not_found_grace_s=5, reconcile_max_wait_s=0)
        await b.submit_order(order(cid="f1"))
        f = await b.get_order("f1")
        assert f is not None and f.qty == 1000 and f.symbol == "EURUSD"
        fake.script[("POST", f"{A}/orders")] = [lambda r: fake.cancel(fake.body(r))]
        with pytest.raises(BrokerError):
            await b.submit_order(order(cid="c1"))
        with pytest.raises(OandaOrderClosedUnfilled):
            await b.get_order("c1")
        fake.script[("POST", f"{A}/orders")] = [httpx.ReadTimeout("x")]
        with pytest.raises(OandaUnknownStatus):
            await b.submit_order(order(cid="t1"))
        with pytest.raises(TransientBrokerError, match="grace"):
            await b.get_order("t1")  # not visible yet, but could still land
        clock.t += 6
        with pytest.raises(BrokerOrderNotFound):
            await b.get_order("t1")
        fake.orders["p1"] = {"state": "PENDING", "clientExtensions": {"id": "p1"}}
        with pytest.raises(TransientBrokerError, match="PENDING"):
            await b.get_order("p1")
        await b.close()
    run(go())


def test_get_order_unknown_to_process_rebuilds_order() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        fake.fill({"instrument": "XAU_USD", "units": "-3", "clientExtensions": {"id": "old-1"}}, price="2000")
        f = await b.get_order("old-1")
        assert f is not None and (f.symbol, f.side, f.qty, f.asset_class) == (
            "XAUUSD", Side.SELL, 3, AssetClass.COMMODITY)
        await b.close()
    run(go())


def test_cancel_all_only_touches_own_tagged_orders() -> None:
    async def go() -> None:
        b, fake, *_ = await started()
        fake.pending = [{"id": "1", "clientExtensions": {"tag": "fluyt"}},
                        {"id": "2", "clientExtensions": {"tag": "manual"}}, {"id": "3"}]
        await b.cancel_all()
        assert [r.url.path for r in fake.reqs if r.method == "PUT"] == [f"{A}/orders/1/cancel"]
        fake.script[("PUT", f"{A}/orders/1/cancel")] = [fake.json(400, {"errorCode": "X"})]
        with pytest.raises(TransientBrokerError, match="1 order"):
            await b.cancel_all()
        await b.close()
    run(go())


# ---- config + real executor ----------------------------------------------------------------
def test_from_config_needs_section_and_env() -> None:
    app = load_config(FX_EXAMPLE, env={})
    with pytest.raises(RuntimeError, match="OANDA_PRACTICE_API_TOKEN"):
        OandaBroker.from_config(app, None, to_base, env={})
    b = OandaBroker.from_config(app, None, to_base, env={"OANDA_PRACTICE_API_TOKEN": "t",
                                                         "OANDA_PRACTICE_ACCOUNT_ID": "1"})
    assert not b.is_live and set(b._inst) == {"EURUSD", "GBPUSD", "AUDUSD", "USDJPY", "AUDJPY",
                                                "XAUUSD", "XAGUSD"}
    asyncio.run(b.close())
    with pytest.raises(RuntimeError, match="no `oanda:` section"):
        OandaBroker.from_config(app.model_copy(update={"oanda": None}), None, to_base, env={})


def _harness(tmp: Path, b: OandaBroker, clock: Clock) -> Harness:
    h = Harness(tmp, broker=b, broker_timeout_s=2.0, broker_retries=2)
    h.clock.t = clock.t
    h.prices.set("EURUSD", "1.1")
    return h


def test_executor_fill_and_5xx_reconcile(tmp_path: Path) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        h = _harness(tmp_path, b, clock)

        def lost(r: httpx.Request) -> httpx.Response:
            fake.fill(fake.body(r))  # OANDA filled it, but the answer is a 502
            return fake.json(502, {})

        async def body(h: Harness) -> None:
            rep = await h.ex.submit(order(cid="x1"))
            assert rep.status is ExecStatus.FILLED
            fake.script[("POST", f"{A}/orders")] = [lost]
            rep = await h.ex.submit(order(cid="x2"))
            assert rep.status is ExecStatus.FILLED and len(h.gate.fills) == 2
            assert len(fake.sent(f"{A}/orders", "POST")) == 2  # never resubmitted
            assert not h.kill.is_tripped
        await h.run(body)
        await b.close()
    run(go())


def test_executor_unresolved_timeout_trips_kill_switch(tmp_path: Path) -> None:
    async def go() -> None:
        b, fake, clock, _ = await started(reconcile_max_wait_s=0)
        fake.script[("POST", f"{A}/orders")] = [httpx.ReadTimeout("x")]
        h = _harness(tmp_path, b, clock)

        async def body(h: Harness) -> None:
            rep = await h.ex.submit(order(cid="k1"))  # frozen clock: grace never passes
            assert rep.status is ExecStatus.UNKNOWN and h.kill.is_tripped and not h.gate.fills
        await h.run(body)
        await b.close()
    run(go())



# ---- account (risk.leverage) ------------------------------------------------------------------
def _summary(nav: str, used: str) -> Any:
    return lambda r: FakeOanda.json(200, {"account": {"currency": "USD", "id": ACCT, "NAV": nav,
                                                      "marginUsed": used}})


def test_get_account_nav_and_margin_level() -> None:
    async def go() -> None:
        b, fake, clock, _ = await started()
        fake.script[("GET", f"{A}/summary")] = [_summary("10150.5", "150.0"), _summary("10000", "0")]
        a = await b.get_account()
        assert a.equity == Decimal("10150.5") and a.margin_used == Decimal("150.0")
        assert a.margin_level_pct == Decimal("10150.5") / Decimal(150) * 100
        assert a.stop_out_level_pct == 50 and a.ts == clock.t
        flat = await b.get_account()
        assert flat.margin_level_pct is None
    run(go())


def test_get_account_missing_fields_is_transient() -> None:
    async def go() -> None:
        b, fake, _, _ = await started()
        fake.script[("GET", f"{A}/summary")] = [lambda r: FakeOanda.json(200, {"account": {"currency": "USD"}})]
        with pytest.raises(TransientBrokerError):
            await b.get_account()
    run(go())
