"""Binance spot broker adapter (REST, HMAC-SHA256). ORDER PATH: only the OrderExecutor calls this.

Contract with the executor (fluyt.execution.broker):
- submit_order: IOC (LIMIT+timeInForce=IOC, or MARKET). Returns the Fill. Raises
  TransientBrokerError ONLY when Binance definitely did not accept the order (connect failure,
  429/418, local rate-limit refusal, -1003/-1015/-1021). Raises BrokerError for definitive
  rejects (incl. IOC that expired with nothing filled). Raises BinanceUnknownStatus (NOT a
  BrokerError) when the order may exist: 5xx, -1006/-1007, read/write timeout, bad response.
  The executor then reconciles with get_order and never resubmits.
- get_order: Fill if filled (any amount), BrokerOrderNotFound if Binance has no record after the
  order's recvWindow has passed, BinanceOrderClosedUnfilled (a BrokerOrderNotFound) if it closed
  with zero fill, TransientBrokerError while the answer is not yet final.
- client_order_id is sent as newClientOrderId. Binance only enforces uniqueness among OPEN
  orders, so this adapter refuses to send the same id twice in its lifetime.
Prices/fees from Binance are in the instrument's quote currency (e.g. USDT) and are converted
to account base currency with to_base(); if that fails after a real fill we fail closed
(BinanceUnknownStatus -> executor reconcile -> unknown -> kill switch).
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any, Protocol, Self
from urllib.parse import urlencode

import httpx

from fluyt.brokers.binance.config import BinanceConfig
from fluyt.execution.broker import (
    BrokerError, BrokerOrderNotFound, TransientBrokerError, call_with_retry,
)
from fluyt.models import AssetClass, Fill, Order, OrderType, Side

if TYPE_CHECKING:
    from fluyt.config import AppConfig

MAINNET_URL = "https://api.binance.com"
TESTNET_URL = "https://testnet.binance.vision"
VENUE = "binance"
ENV_LIVE = ("BINANCE_API_KEY", "BINANCE_API_SECRET")
ENV_TESTNET = ("BINANCE_TESTNET_API_KEY", "BINANCE_TESTNET_API_SECRET")

_CID_RE = re.compile(r"^[.A-Za-z0-9:/_-]{1,36}$")
_WORKING = frozenset({"NEW", "PARTIALLY_FILLED", "PENDING_NEW", "PENDING_CANCEL"})
_TERMINAL = frozenset({"FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"})
_UNKNOWN_CODES = frozenset({-1006, -1007})  # "execution status unknown"
_RETRY_CODES = frozenset({-1003, -1015, -1021})  # rejected before matching
_ORDER_NOT_FOUND, _NO_OPEN_ORDERS, _BAD_TIMESTAMP = -2013, -2011, -1021
_INTERVAL_S = {"S": 1, "M": 60, "H": 3600, "D": 86_400}
_MAX_MSG = 200

ToBase = Callable[[str, Decimal], Decimal | None]
Emit = Callable[..., None]


class BinanceUnknownStatus(Exception):
    """Order may or may not exist at Binance. Deliberately NOT a BrokerError: the executor must
    reconcile via get_order, never treat this as a reject."""


class BinanceApiError(BrokerError):
    def __init__(self, path: str, status: int, code: int | None, msg: str) -> None:
        super().__init__(f"{path}: HTTP {status} code={code} {msg}")
        self.code = code


class BinanceOrderClosedUnfilled(BrokerOrderNotFound):
    """Order exists but closed with zero fill. Subclasses BrokerOrderNotFound so the executor
    releases the risk reservation (it has no separate 'closed unfilled' result)."""


class Instrument(Protocol):
    """Structural view of fluyt.instruments.Instrument (feeds thread)."""

    @property
    def venue(self) -> str: ...
    @property
    def venue_symbol(self) -> str: ...
    @property
    def base_asset(self) -> str: ...
    @property
    def quote_ccy(self) -> str: ...


class _Secret:
    __slots__ = ("_v",)

    def __init__(self, v: str) -> None:
        if not v:
            raise ValueError("empty secret")
        self._v = v

    def get(self) -> str:
        return self._v

    def __repr__(self) -> str:
        return "<secret>"

    __str__ = __repr__


@dataclass(frozen=True, slots=True)
class SymbolRules:
    status: str
    step: Decimal
    min_qty: Decimal
    max_qty: Decimal
    market_max_qty: Decimal  # 0 = no extra market limit
    tick: Decimal  # 0 = no tick rule
    min_price: Decimal
    max_price: Decimal
    min_notional: Decimal

    @classmethod
    def parse(cls, s: dict[str, Any]) -> SymbolRules:
        f = {x["filterType"]: x for x in s.get("filters", [])}
        lot, mlot, px = f.get("LOT_SIZE", {}), f.get("MARKET_LOT_SIZE", {}), f.get("PRICE_FILTER", {})
        notional = f.get("NOTIONAL", f.get("MIN_NOTIONAL", {}))
        d = lambda m, k: Decimal(str(m.get(k, "0")))  # noqa: E731
        if d(lot, "stepSize") <= 0:
            raise ValueError(f"{s.get('symbol')}: missing LOT_SIZE stepSize")
        return cls(s.get("status", ""), d(lot, "stepSize"), d(lot, "minQty"), d(lot, "maxQty"),
                   d(mlot, "maxQty"), d(px, "tickSize"), d(px, "minPrice"), d(px, "maxPrice"),
                   d(notional, "minNotional"))


@dataclass(frozen=True, slots=True)
class _Limiter:
    header: str  # lower-case response header carrying the current count
    window_s: int
    limit: int
    is_order: bool


def _round(x: Decimal, step: Decimal, rounding: str) -> Decimal:
    return (x / step).to_integral_value(rounding=rounding) * step if step > 0 else x


def _fmt(x: Decimal) -> str:
    s = format(x, "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


class BinanceRestBase:
    """Shared Binance REST plumbing (spot and USD-M futures): HMAC signing, clock sync, rate-limit
    budget, error classification and the get_order reconcile loop. Subclasses set the class
    constants below and implement start/submit_order/cancel_all/_fill_from_query."""

    VENUE = "binance"
    MAINNET_URL = MAINNET_URL
    TESTNET_URL = TESTNET_URL
    ENV_LIVE = ENV_LIVE
    ENV_TESTNET = ENV_TESTNET
    CONFIG_SECTION = "binance"  # AppConfig attribute holding this adapter's config
    TIME_PATH = "/api/v3/time"
    ORDER_PATH = "/api/v3/order"
    ORDER_QUERY_WEIGHT = 4

    def __init__(self, cfg: BinanceConfig, instruments: Mapping[str, Instrument], to_base: ToBase,
                 api_key: str, api_secret: str, *, live: bool,
                 transport: httpx.AsyncBaseTransport | None = None,
                 clock: Callable[[], float] = time.time, emit: Emit | None = None) -> None:
        self._inst = {k: v for k, v in instruments.items() if v.venue == self.VENUE}
        if not self._inst:
            raise ValueError(f"no instruments with venue {self.VENUE!r}")
        self._cfg, self._to_base, self._clock = cfg, to_base, clock
        self._emit: Emit = emit or (lambda *a, **k: None)
        self._live = live
        self._secret = _Secret(api_secret)
        self.base_url = self.MAINNET_URL if live else self.TESTNET_URL
        self._http = httpx.AsyncClient(
            base_url=self.base_url, transport=transport,
            timeout=httpx.Timeout(cfg.http_timeout_s, connect=cfg.connect_timeout_s),
            headers={"X-MBX-APIKEY": _Secret(api_key).get()})
        self._rules: dict[str, SymbolRules] = {}
        self._limiters: list[_Limiter] = []
        self._usage: dict[str, tuple[int, int]] = {}  # header -> (window id, count)
        self._blocked_until = 0.0
        self._offset_ms = 0.0
        self._resync = False
        self._started = False
        self._sent: dict[str, tuple[Order, float]] = {}  # cid -> (order, signed timestamp s)

    def __repr__(self) -> str:
        return f"{type(self).__name__}(live={self._live}, url={self.base_url})"

    @property
    def is_live(self) -> bool:
        return self._live

    @classmethod
    def from_config(cls, app: AppConfig, instruments: Mapping[str, Instrument] | None,
                    to_base: ToBase, env: Mapping[str, str] | None = None,
                    **kw: Any) -> Self:
        """Mainnet only when app.is_live (mode: live + live_confirmed: true). Keys only from env,
        with different variable names per network so a mainnet key is never used on testnet.
        instruments=None uses app.instruments; to_base is normally FeedManager.fx.to_base."""
        if instruments is None:
            instruments = app.instruments
        section = getattr(app, cls.CONFIG_SECTION)
        if section is None:
            raise RuntimeError(f"config has no `{cls.CONFIG_SECTION}:` section")
        env = os.environ if env is None else env
        live = app.is_live
        kn, sn = cls.ENV_LIVE if live else cls.ENV_TESTNET
        key, secret = env.get(kn, ""), env.get(sn, "")
        if not key or not secret:
            raise RuntimeError(f"{kn} and {sn} must be set")
        return cls(section, instruments, to_base, key, secret, live=live, **kw)

    async def close(self) -> None:
        await self._http.aclose()

    def _set_limiters(self, info: dict[str, Any]) -> None:
        """Weight / order-count budgets from an exchangeInfo `rateLimits` list (same shape on
        spot and futures; counts come back in X-MBX-USED-WEIGHT-* / X-MBX-ORDER-COUNT-* headers)."""
        self._limiters = [
            _Limiter(f"x-mbx-{'used-weight' if rl['rateLimitType'] == 'REQUEST_WEIGHT' else 'order-count'}"
                     f"-{rl['intervalNum']}{rl['interval'][0]}".lower(),
                     int(rl["intervalNum"]) * _INTERVAL_S[rl["interval"][0]], int(rl["limit"]),
                     rl["rateLimitType"] == "ORDERS")
            for rl in info.get("rateLimits", []) if rl.get("rateLimitType") in ("REQUEST_WEIGHT", "ORDERS")
        ]

    # ---- reconcile -------------------------------------------------------------------
    async def get_order(self, client_order_id: str) -> Fill | None:
        sent = self._sent.get(client_order_id)
        order = sent[0] if sent else None
        insts = [(order.symbol, self._inst[order.symbol])] if order else list(self._inst.items())
        deadline = (sent[1] + self._cfg.recv_window_ms / 1000 + self._cfg.not_found_grace_s
                    if sent and sent[1] else 0.0)
        waited = 0.0
        while True:
            for sym, inst in insts:
                try:
                    data = await self._read("GET", self.ORDER_PATH, {
                        "symbol": inst.venue_symbol, "origClientOrderId": client_order_id},
                        signed=True, weight=self.ORDER_QUERY_WEIGHT)
                except BrokerOrderNotFound:
                    continue
                return await self._fill_from_query(client_order_id, sym, inst, order, data)
            remaining = deadline - self._server_now()
            if remaining <= 0:
                raise BrokerOrderNotFound(client_order_id)
            budget = self._cfg.reconcile_max_wait_s - waited
            if budget <= 0:  # still inside recvWindow: a late arrival could still be accepted
                raise TransientBrokerError("order not visible yet; recvWindow not elapsed")
            step = min(remaining, budget, 0.25)
            await asyncio.sleep(step)
            waited += step

    async def _fill_from_query(self, cid: str, sym: str, inst: Instrument, order: Order | None,
                               data: Any) -> Fill:
        raise NotImplementedError

    @staticmethod
    def _dec(v: Any) -> Decimal:
        try:
            d = Decimal(str(v))
        except (InvalidOperation, ValueError):
            raise BinanceUnknownStatus(f"unparseable number {v!r}") from None
        if not d.is_finite():
            raise BinanceUnknownStatus(f"non-finite number {v!r}")
        return d

    # ---- transport ---------------------------------------------------------------------
    def _server_now(self) -> float:
        return self._clock() + self._offset_ms / 1000

    def _mark_sent(self, order: Order, ts_ms: int) -> None:
        self._sent[order.client_order_id] = (order, ts_ms / 1000)

    async def _sync_time(self) -> None:
        t0 = self._clock()
        data = await self._read("GET", self.TIME_PATH, None, weight=1)
        t1 = self._clock()
        self._offset_ms = float(data["serverTime"]) - (t0 + t1) / 2 * 1000
        self._resync = False

    async def _read(self, method: str, path: str, params: dict[str, str] | None, *,
                    signed: bool = False, weight: int = 1) -> Any:
        """Non-order requests: safe to repeat, so an unknown outcome is just transient."""
        try:
            return await self._send(method, path, params, signed=signed, weight=weight)
        except BinanceUnknownStatus as e:
            raise TransientBrokerError(str(e)) from None

    def _check_budget(self, weight: int, is_order: bool) -> None:
        now = self._server_now()
        if now < self._blocked_until:
            raise TransientBrokerError(f"Binance rate limit: blocked for {self._blocked_until - now:.1f}s")
        for lim in self._limiters:
            if lim.is_order and not is_order:
                continue
            win, used = self._usage.get(lim.header, (-1, 0))
            if win != int(now // lim.window_s):
                used = 0
            cost = 1 if lim.is_order else weight
            if used + cost > lim.limit * self._cfg.rate_limit_headroom:
                raise TransientBrokerError(f"Binance rate limit headroom: {lim.header}={used}/{lim.limit}")

    def _record_usage(self, headers: httpx.Headers) -> None:
        now = self._server_now()
        for lim in self._limiters:
            v = headers.get(lim.header)
            if v is not None and v.isdigit():
                self._usage[lim.header] = (int(now // lim.window_s), int(v))

    async def _send(self, method: str, path: str, params: dict[str, str] | None, *,
                    signed: bool = False, weight: int = 1, is_order: bool = False,
                    on_sign: Callable[[int], None] | None = None) -> Any:
        self._check_budget(weight, is_order)
        if signed and self._resync and path != self.TIME_PATH:
            await self._sync_time()
        p = dict(params or {})
        if signed:
            ts = int(self._clock() * 1000 + self._offset_ms)
            p.update(recvWindow=str(self._cfg.recv_window_ms), timestamp=str(ts))
            payload = urlencode(p)
            sig = hmac.new(self._secret.get().encode(), payload.encode(), hashlib.sha256).hexdigest()
            payload = f"{payload}&signature={sig}"
            if on_sign is not None:
                on_sign(ts)
        else:
            payload = urlencode(p)
        try:
            if method == "POST":
                r = await self._http.post(path, content=payload, headers={
                    "Content-Type": "application/x-www-form-urlencoded"})
            else:
                r = await self._http.request(method, f"{path}?{payload}" if payload else path)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as e:
            raise TransientBrokerError(f"{path}: not sent ({type(e).__name__})") from None
        except httpx.HTTPError as e:  # sent, outcome unknown. No str(e): it may echo the URL.
            raise BinanceUnknownStatus(f"{path}: {type(e).__name__}") from None
        return self._handle(path, r)

    def _handle(self, path: str, r: httpx.Response) -> Any:
        self._record_usage(r.headers)
        sc = r.status_code
        if sc in (418, 429):
            try:
                wait = float(r.headers.get("retry-after", ""))
            except ValueError:
                wait = 60.0 if sc == 418 else 1.0
            self._blocked_until = max(self._blocked_until, self._server_now() + wait)
            self._emit("binance_rate_limited", status=sc, retry_after=wait)
            raise TransientBrokerError(f"{path}: HTTP {sc} rate limited, retry after {wait:g}s")
        try:
            data = r.json()
        except ValueError:
            data = None
        if sc >= 500:
            raise BinanceUnknownStatus(f"{path}: HTTP {sc}")
        if 200 <= sc < 300:
            if data is None:
                raise BinanceUnknownStatus(f"{path}: HTTP {sc} with unparseable body")
            return data
        code = data.get("code") if isinstance(data, dict) else None
        msg = str(data.get("msg", ""))[:_MAX_MSG] if isinstance(data, dict) else ""
        if code in _UNKNOWN_CODES:
            raise BinanceUnknownStatus(f"{path}: code={code} {msg}")
        if code == _BAD_TIMESTAMP:
            self._resync = True
        if code in _RETRY_CODES:
            raise TransientBrokerError(f"{path}: code={code} {msg}")
        if code == _ORDER_NOT_FOUND:
            raise BrokerOrderNotFound(f"{path}: {msg}")
        raise BinanceApiError(path, sc, code, msg)


class BinanceBroker(BinanceRestBase):
    """Binance spot. Testnet unless constructed with live=True (from_config: AppConfig.is_live)."""

    # ---- lifecycle ---------------------------------------------------------------------
    async def start(self) -> None:
        """Sync clock, load symbol filters and rate limits. Fails closed: no trading until done."""
        r = dict(timeout=self._cfg.http_timeout_s + self._cfg.connect_timeout_s,
                 retries=self._cfg.startup_retries, backoff_base=0.5, backoff_max=5.0,
                 retry_on_timeout=True)
        await call_with_retry(self._sync_time, **r)  # type: ignore[arg-type]
        syms = sorted({i.venue_symbol for i in self._inst.values()})
        info = await call_with_retry(lambda: self._read(  # type: ignore[arg-type]
            "GET", "/api/v3/exchangeInfo", {"symbols": json.dumps(syms, separators=(",", ":"))},
            weight=20), **r)
        by_sym = {s["symbol"]: s for s in info.get("symbols", [])}
        missing = [s for s in syms if s not in by_sym]
        if missing:
            raise RuntimeError(f"Binance does not list {missing}")
        self._rules = {s: SymbolRules.parse(by_sym[s]) for s in syms}
        self._set_limiters(info)
        self._started = True
        self._emit("binance_started", live=self._live, symbols=syms)

    # ---- Broker protocol ---------------------------------------------------------------
    async def submit_order(self, order: Order) -> Fill:
        cid = order.client_order_id
        if not self._started:
            raise BrokerError("binance adapter not started")
        inst = self._inst.get(order.symbol)
        if inst is None:
            raise BrokerError(f"{order.symbol} is not mapped to binance")
        if not _CID_RE.fullmatch(cid):
            raise BrokerError(f"client_order_id {cid!r} invalid for Binance (1-36 of [.A-Za-z0-9:/_-])")
        if cid in self._sent:
            raise BrokerError("client_order_id already sent; Binance does not dedupe closed orders")
        params = self._order_params(order, inst)
        self._sent[cid] = (order, 0.0)
        try:
            data = await self._send("POST", "/api/v3/order", params, signed=True, weight=1,
                                    is_order=True, on_sign=lambda ts: self._mark_sent(order, ts))
        except TransientBrokerError:
            del self._sent[cid]  # definitely not accepted: executor may retry with the same id
            raise
        if not isinstance(data, dict) or data.get("clientOrderId") != cid:
            raise BinanceUnknownStatus("order response missing or for another clientOrderId")
        status = str(data.get("status"))
        executed = self._dec(data.get("executedQty"))
        if status in _WORKING:
            raise BinanceUnknownStatus(f"IOC order still {status}")
        if executed <= 0:
            raise BrokerError(f"IOC order {status} with nothing filled")
        fills = data.get("fills") or []
        return self._make_fill(order, inst, data, fills, data.get("transactTime"))

    async def cancel_all(self) -> None:
        """Cancel open orders on every mapped symbol. IOC orders never rest, so this is a backstop."""
        errors: list[BaseException] = []
        for vs in sorted({i.venue_symbol for i in self._inst.values()}):
            try:
                await self._read("DELETE", "/api/v3/openOrders", {"symbol": vs}, signed=True, weight=1)
            except BinanceApiError as e:
                if e.code != _NO_OPEN_ORDERS:
                    errors.append(e)
            except BrokerError as e:
                errors.append(e)
        if errors:
            raise TransientBrokerError(f"cancel_all failed for {len(errors)} symbol(s): {errors[0]}")

    # ---- holdings (fluyt.execution.broker.BalanceSource) ---------------------------------
    def balance_asset(self, symbol: str) -> str | None:
        """Asset whose account balance backs a position in this internal symbol (e.g. BTC)."""
        inst = self._inst.get(symbol)
        return inst.base_asset if inst is not None else None

    async def get_balances(self) -> dict[str, Decimal]:
        """Total (free + locked) holding per asset. Read-only, safe to repeat."""
        data = await self._read("GET", "/api/v3/account", {"omitZeroBalances": "true"},
                                signed=True, weight=20)
        if not isinstance(data, dict) or not isinstance(data.get("balances"), list):
            raise TransientBrokerError("account response without balances")
        out: dict[str, Decimal] = {}
        try:
            for b in data["balances"]:
                out[str(b["asset"])] = self._dec(b["free"]) + self._dec(b["locked"])
        except (KeyError, TypeError, BinanceUnknownStatus) as e:
            raise TransientBrokerError(f"unparseable account balances: {e!r}") from None
        return out

    # ---- order building / parsing -----------------------------------------------------
    def _order_params(self, o: Order, inst: Instrument) -> dict[str, str]:
        vs = inst.venue_symbol
        r = self._rules[vs]
        if r.status != "TRADING":
            raise BrokerError(f"{vs} status {r.status}")
        if o.qty <= 0 or not o.qty.is_finite():
            raise BrokerError("qty must be > 0")
        qty = _round(o.qty, r.step, ROUND_FLOOR)  # never more than the risk gate approved
        cap = r.market_max_qty if o.order_type is OrderType.MARKET and r.market_max_qty > 0 else r.max_qty
        if qty <= 0 or qty < r.min_qty:
            raise BrokerError(f"qty {o.qty} below Binance minimum for {vs} (step {r.step}, min {r.min_qty})")
        if cap > 0 and qty > cap:
            raise BrokerError(f"qty {qty} above Binance maximum {cap} for {vs}")
        p = {"symbol": vs, "side": "BUY" if o.side is Side.BUY else "SELL",
             "newClientOrderId": o.client_order_id, "newOrderRespType": "FULL", "quantity": _fmt(qty)}
        if o.order_type is OrderType.MARKET:
            p["type"] = "MARKET"
            return p
        if o.limit_price is None or not o.limit_price.is_finite() or o.limit_price <= 0:
            raise BrokerError("limit order needs a positive limit_price")
        # Order.limit_price is in account base currency (e.g. USD); Binance wants the quote
        # currency (e.g. USDT). No trustworthy rate -> definitive reject, nothing is sent.
        rate = self._to_base(inst.quote_ccy, Decimal(1))
        if rate is None or not rate.is_finite() or rate <= 0:
            raise BrokerError(f"no {inst.quote_ccy}->base rate to convert limit price; not sent")
        # Round toward the passive side: never a worse price than the strategy asked for.
        px = _round(o.limit_price / rate, r.tick, ROUND_FLOOR if o.side is Side.BUY else ROUND_CEILING)
        if px <= 0 or (r.min_price > 0 and px < r.min_price) or (r.max_price > 0 and px > r.max_price):
            raise BrokerError(f"limit price {px} outside Binance range for {vs}")
        if r.min_notional > 0 and px * qty < r.min_notional:
            raise BrokerError(f"notional {px * qty} below Binance minimum {r.min_notional}")
        p.update(type="LIMIT", timeInForce="IOC", price=_fmt(px))
        return p

    async def _fill_from_query(self, cid: str, sym: str, inst: Instrument, order: Order | None,
                               data: Any) -> Fill:
        if not isinstance(data, dict) or data.get("clientOrderId") != cid:
            raise TransientBrokerError("order query returned another order")
        status = str(data.get("status"))
        if status in _WORKING:
            raise TransientBrokerError(f"order still {status}")
        if status not in _TERMINAL:
            raise TransientBrokerError(f"unexpected order status {status}")
        if self._dec(data.get("executedQty")) <= 0:
            raise BinanceOrderClosedUnfilled(f"{cid} {status} with nothing filled")
        trades = await self._read("GET", "/api/v3/myTrades", {
            "symbol": inst.venue_symbol, "orderId": str(data.get("orderId"))}, signed=True, weight=5)
        fills = [{"price": t["price"], "qty": t["qty"], "commission": t["commission"],
                  "commissionAsset": t["commissionAsset"]} for t in trades or []]
        if order is None:  # not sent by this process (e.g. after restart): rebuild what we can
            order = Order(cid, sym, AssetClass.CRYPTO, Side.BUY if data.get("side") == "BUY" else Side.SELL,
                          self._dec(data.get("origQty")), OrderType.MARKET, None, "", 0.0, 0.0)
        try:
            return self._make_fill(order, inst, data, fills, data.get("updateTime"))
        except BinanceUnknownStatus as e:  # e.g. no FX rate yet: let the executor retry
            raise TransientBrokerError(str(e)) from None

    def _make_fill(self, o: Order, inst: Instrument, data: dict[str, Any],
                   fills: list[dict[str, Any]], ts_ms: Any) -> Fill:
        executed = self._dec(data.get("executedQty"))
        quote = self._dec(data.get("cummulativeQuoteQty"))
        if executed <= 0 or quote <= 0:
            raise BinanceUnknownStatus("fill with non-positive qty or quote amount")
        price_q = quote / executed
        fee_q, fee_other = Decimal(0), Decimal(0)  # quote-ccy fees; fees already in base ccy
        for f in fills:
            c, asset = self._dec(f.get("commission")), str(f.get("commissionAsset"))
            if c == 0 or asset == inst.quote_ccy:
                fee_q += c
            elif asset == inst.base_asset:
                fee_q += c * self._dec(f.get("price"))
            else:  # e.g. BNB: convert directly if the FX helper knows it, else record as 0
                conv = self._to_base(asset, c)
                if conv is None:
                    self._emit("binance_fee_unpriced", cid=o.client_order_id, asset=asset, amount=c)
                else:
                    fee_other += conv
        price = self._to_base(inst.quote_ccy, price_q)
        fee = self._to_base(inst.quote_ccy, fee_q)
        if price is None or fee is None or price <= 0:
            raise BinanceUnknownStatus(f"filled, but no {inst.quote_ccy}->base rate to price it")
        try:
            ts = float(ts_ms) / 1000
        except (TypeError, ValueError):
            ts = self._clock()
        return Fill(o.client_order_id, o.symbol, o.asset_class, o.side, executed, price,
                    fee + fee_other, ts)
