"""OANDA v20 broker adapter (REST, bearer token). ORDER PATH: only the OrderExecutor calls this.
Practice (api-fxpractice) unless AppConfig.is_live.

Contract with the executor (fluyt.execution.broker), same shape as the Binance adapter:
- submit_order: MARKET orders are FOK, LIMIT orders are IOC, positionFill REDUCE_FIRST (net
  position, like the risk gate). Returns the Fill. Raises TransientBrokerError ONLY when OANDA
  definitely did not get the order (connect failure, 429, local rate cap). BrokerError for
  definitive rejects/cancels (incl. FOK/IOC with nothing filled, market halted, margin).
  OandaUnknownStatus (NOT a BrokerError) when the order may exist: 5xx, read timeout, bad body,
  or CLIENT_ORDER_ID_ALREADY_EXISTS. The executor then reconciles with get_order; never resubmits.
- get_order: GET /orders/@<client id>. Fill if filled (any amount); OandaOrderClosedUnfilled (a
  BrokerOrderNotFound) if it closed with nothing filled; BrokerOrderNotFound if OANDA has no record
  once not_found_grace_s has passed since the send; TransientBrokerError while not yet final.
- client_order_id goes in clientExtensions.id. This adapter refuses to send an id twice.
- Units: Order.qty is in base_asset units (EUR for EUR_USD, oz for XAU_USD), rounded DOWN to the
  instrument's tradeUnitsPrecision (never more than the risk gate approved).
- Prices from OANDA are in the quote currency; converted with to_base(). Fees (commission +
  guaranteed-stop fee) are in the account currency, which start() requires to be the base currency.
- Every Fill carries quote_price (fill price in the quote currency, e.g. JPY for AUD_JPY): the
  risk gate needs it to track USD/JPY and AUD/JPY P&L in yen and convert it to USD.
"""
from __future__ import annotations

import asyncio
import json
import re
import time
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any, Protocol

import httpx

from fluyt.brokers.oanda.config import OandaConfig
from fluyt.execution.broker import (
    BrokerError, BrokerOrderNotFound, TransientBrokerError, call_with_retry,
)
from fluyt.models import AccountState, AssetClass, Fill, Order, OrderType, Side
from fluyt.oanda import OandaCredentials, credentials

if TYPE_CHECKING:
    from fluyt.config import AppConfig

VENUE = "oanda"
_CID_RE = re.compile(r"^[A-Za-z0-9_.:/-]{1,128}$")
_PENDING = frozenset({"PENDING", "TRIGGERED"})
_MAX_MSG = 200

ToBase = Callable[[str, Decimal], Decimal | None]
Emit = Callable[..., None]


class OandaUnknownStatus(Exception):
    """Order may or may not exist at OANDA. Deliberately NOT a BrokerError: the executor must
    reconcile via get_order, never treat this as a reject."""


class OandaApiError(BrokerError):
    def __init__(self, path: str, status: int, code: str, msg: str) -> None:
        super().__init__(f"{path}: HTTP {status} {code} {msg}".rstrip())
        self.code = code


class OandaOrderClosedUnfilled(BrokerOrderNotFound):
    """Order exists but closed with zero fill (executor releases the risk reservation)."""


class Instrument(Protocol):
    @property
    def venue(self) -> str: ...
    @property
    def venue_symbol(self) -> str: ...
    @property
    def base_asset(self) -> str: ...
    @property
    def quote_ccy(self) -> str: ...


@dataclass(frozen=True, slots=True)
class InstrumentRules:
    units_step: Decimal  # 10 ** -tradeUnitsPrecision
    min_units: Decimal
    max_units: Decimal  # 0 = no limit given
    price_tick: Decimal  # 10 ** -displayPrecision

    @classmethod
    def parse(cls, d: dict[str, Any]) -> InstrumentRules:
        try:
            up, dp = int(d["tradeUnitsPrecision"]), int(d["displayPrecision"])
            return cls(Decimal(1).scaleb(-up), Decimal(str(d.get("minimumTradeSize", "1"))),
                       Decimal(str(d.get("maximumOrderUnits", "0"))), Decimal(1).scaleb(-dp))
        except (KeyError, TypeError, ValueError, InvalidOperation) as e:
            raise ValueError(f"{d.get('name')}: bad instrument details ({e!r})") from None


def _round(x: Decimal, step: Decimal, rounding: str) -> Decimal:
    return (x / step).to_integral_value(rounding=rounding) * step


def _fmt(x: Decimal) -> str:
    s = format(x, "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


class OandaBroker:
    """OANDA v20. Practice unless constructed with credentials for live (from_config: is_live)."""

    def __init__(self, cfg: OandaConfig, instruments: Mapping[str, Instrument], to_base: ToBase,
                 creds: OandaCredentials, *, base_currency: str = "USD",
                 asset_classes: Mapping[str, AssetClass] | None = None,
                 transport: httpx.AsyncBaseTransport | None = None,
                 clock: Callable[[], float] = time.time, emit: Emit | None = None) -> None:
        self._inst = {k: v for k, v in instruments.items() if v.venue == VENUE}
        if not self._inst:
            raise ValueError("no instruments with venue 'oanda'")
        self._by_vs = {v.venue_symbol: k for k, v in self._inst.items()}
        self._cfg, self._to_base, self._clock, self._creds = cfg, to_base, clock, creds
        self._base = base_currency
        self._classes = dict(asset_classes or {})
        self._emit: Emit = emit or (lambda *a, **k: None)
        self._acct = f"/v3/accounts/{creds.account_id}"
        self._http = httpx.AsyncClient(
            base_url=creds.api_url, transport=transport, headers=creds.headers(),
            timeout=httpx.Timeout(cfg.http_timeout_s, connect=cfg.connect_timeout_s))
        self._rules: dict[str, InstrumentRules] = {}
        self._recent: deque[float] = deque()
        self._started = False
        self._sent: dict[str, tuple[Order, float]] = {}  # cid -> (order, send time)

    def __repr__(self) -> str:
        return f"OandaBroker(live={self._creds.live}, url={self.base_url})"

    @property
    def is_live(self) -> bool:
        return self._creds.live

    @property
    def base_url(self) -> str:
        return self._creds.api_url

    @classmethod
    def from_config(cls, app: AppConfig, instruments: Mapping[str, Instrument] | None,
                    to_base: ToBase, env: Mapping[str, str] | None = None, **kw: Any) -> OandaBroker:
        """Live only when app.is_live. Token/account only from env (fluyt.oanda), with different
        variable names per environment. to_base is normally FeedManager.fx.to_base."""
        import os
        if app.oanda is None:
            raise RuntimeError("config has no `oanda:` section")
        creds = credentials(os.environ if env is None else env, live=app.is_live)
        return cls(app.oanda, app.instruments if instruments is None else instruments, to_base, creds,
                   base_currency=app.base_currency,
                   asset_classes={s: v.asset_class for s, v in app.risk.symbols.items()}, **kw)

    # ---- lifecycle ---------------------------------------------------------------------
    async def start(self) -> None:
        """Check account currency and load instrument rules. Fails closed: no trading until done."""
        r = dict(timeout=self._cfg.http_timeout_s + self._cfg.connect_timeout_s,
                 retries=self._cfg.startup_retries, backoff_base=0.5, backoff_max=5.0,
                 retry_on_timeout=True)
        summary = await call_with_retry(lambda: self._read("GET", f"{self._acct}/summary"), **r)  # type: ignore[arg-type]
        ccy = (summary.get("account") or {}).get("currency") if isinstance(summary, dict) else None
        if ccy != self._base:
            raise RuntimeError(f"OANDA account currency is {ccy!r}, config base_currency is {self._base}")
        names = sorted({i.venue_symbol for i in self._inst.values()})
        info = await call_with_retry(lambda: self._read(  # type: ignore[arg-type]
            "GET", f"{self._acct}/instruments", {"instruments": ",".join(names)}), **r)
        by_name = {d.get("name"): d for d in (info.get("instruments") or [])} if isinstance(info, dict) else {}
        missing = [n for n in names if n not in by_name]
        if missing:
            raise RuntimeError(f"OANDA account cannot trade {missing}")
        self._rules = {n: InstrumentRules.parse(by_name[n]) for n in names}
        self._started = True
        self._emit("oanda_started", live=self.is_live, instruments=names)

    async def close(self) -> None:
        await self._http.aclose()

    # ---- Broker protocol ---------------------------------------------------------------
    async def submit_order(self, order: Order) -> Fill:
        cid = order.client_order_id
        if not self._started:
            raise BrokerError("oanda adapter not started")
        inst = self._inst.get(order.symbol)
        if inst is None:
            raise BrokerError(f"{order.symbol} is not mapped to oanda")
        if not _CID_RE.fullmatch(cid):
            raise BrokerError(f"client_order_id {cid!r} invalid for OANDA (1-128 of [A-Za-z0-9_.:/-])")
        if cid in self._sent:
            raise BrokerError("client_order_id already sent by this process")
        body = self._order_body(order, inst)
        self._sent[cid] = (order, self._clock())
        try:
            data = await self._send("POST", f"{self._acct}/orders", body=body, is_order=True)
        except TransientBrokerError:
            del self._sent[cid]  # definitely not received: executor may retry with the same id
            raise
        if not isinstance(data, dict):
            raise OandaUnknownStatus("order response is not an object")
        created = data.get("orderCreateTransaction") or {}
        got = (created.get("clientExtensions") or {}).get("id") if isinstance(created, dict) else None
        if got is not None and got != cid:
            raise OandaUnknownStatus("order response for another client id")
        fill = data.get("orderFillTransaction")
        if isinstance(fill, dict):
            return self._make_fill(order, inst, fill)
        cancel = data.get("orderCancelTransaction")
        if isinstance(cancel, dict):
            raise BrokerError(f"order cancelled with nothing filled: {str(cancel.get('reason'))[:_MAX_MSG]}")
        raise OandaUnknownStatus("order accepted but neither filled nor cancelled")

    async def get_order(self, client_order_id: str) -> Fill | None:
        sent = self._sent.get(client_order_id)
        order = sent[0] if sent else None
        deadline = sent[1] + self._cfg.not_found_grace_s if sent else 0.0
        waited = 0.0
        while True:
            try:
                data = await self._read("GET", f"{self._acct}/orders/@{client_order_id}")
            except BrokerOrderNotFound:
                remaining = deadline - self._clock()
                if remaining <= 0:
                    raise
                budget = self._cfg.reconcile_max_wait_s - waited
                if budget <= 0:
                    raise TransientBrokerError("order not visible yet; grace period not over") from None
                step = min(remaining, budget, 0.25)
                await asyncio.sleep(step)
                waited += step
                continue
            return await self._fill_from_query(client_order_id, order, data)

    async def cancel_all(self) -> None:
        """Cancel this bot's pending orders (clientExtensions.tag). FOK/IOC never rest, so this is a
        backstop. Orders placed by hand or by other tools in the account are left alone."""
        data = await self._read("GET", f"{self._acct}/pendingOrders")
        orders = data.get("orders") if isinstance(data, dict) else None
        if not isinstance(orders, list):
            raise TransientBrokerError("pendingOrders response without orders")
        errors: list[BaseException] = []
        for o in orders:
            if (o.get("clientExtensions") or {}).get("tag") != self._cfg.order_tag:
                continue
            try:
                await self._read("PUT", f"{self._acct}/orders/{o.get('id')}/cancel")
            except BrokerOrderNotFound:
                pass  # already gone
            except BrokerError as e:
                errors.append(e)
        if errors:
            raise TransientBrokerError(f"cancel_all failed for {len(errors)} order(s): {errors[0]}")

    # ---- order building / parsing -----------------------------------------------------
    # ---- AccountSource (risk.leverage, margin alerts) -------------------------------------
    async def get_account(self) -> AccountState:
        """NAV, used margin and margin level (NAV / marginUsed). OANDA closes positions out when
        NAV falls to half of the margin used, i.e. a margin level of 50%."""
        now = self._clock()
        data = await self._read("GET", f"{self._acct}/summary")
        a = data.get("account") if isinstance(data, dict) else None
        if not isinstance(a, dict) or "NAV" not in a or "marginUsed" not in a:
            raise TransientBrokerError("OANDA account summary without NAV / marginUsed")
        if a.get("currency") != self._base:
            raise BrokerError(f"OANDA account currency changed to {a.get('currency')!r}")
        nav, used = self._dec(a["NAV"]), self._dec(a["marginUsed"])
        level = nav / used * 100 if used > 0 else None
        return AccountState(nav, used, now, level, Decimal(50))

    def _order_body(self, o: Order, inst: Instrument) -> dict[str, Any]:
        r = self._rules[inst.venue_symbol]
        if o.qty <= 0 or not o.qty.is_finite():
            raise BrokerError("qty must be > 0")
        units = _round(o.qty, r.units_step, ROUND_FLOOR)
        if units <= 0 or units < r.min_units:
            raise BrokerError(f"qty {o.qty} below OANDA minimum for {inst.venue_symbol} "
                              f"(step {r.units_step}, min {r.min_units})")
        if r.max_units > 0 and units > r.max_units:
            raise BrokerError(f"qty {units} above OANDA maximum {r.max_units} for {inst.venue_symbol}")
        ext = {"id": o.client_order_id, "tag": self._cfg.order_tag, "comment": o.strategy_id[:100]}
        body: dict[str, Any] = {
            "instrument": inst.venue_symbol, "units": _fmt(units * o.side.sign),
            "positionFill": "REDUCE_FIRST", "clientExtensions": ext}
        if o.order_type is OrderType.MARKET:
            body.update(type="MARKET", timeInForce="FOK")
            return {"order": body}
        if o.limit_price is None or not o.limit_price.is_finite() or o.limit_price <= 0:
            raise BrokerError("limit order needs a positive limit_price")
        rate = self._to_base(inst.quote_ccy, Decimal(1))  # limit_price is base ccy
        if rate is None or not rate.is_finite() or rate <= 0:
            raise BrokerError(f"no {inst.quote_ccy}->base rate to convert limit price; not sent")
        px = _round(o.limit_price / rate, r.price_tick, ROUND_FLOOR if o.side is Side.BUY else ROUND_CEILING)
        if px <= 0:
            raise BrokerError(f"limit price {px} invalid for {inst.venue_symbol}")
        body.update(type="LIMIT", timeInForce="IOC", price=_fmt(px))
        return {"order": body}

    async def _fill_from_query(self, cid: str, order: Order | None, data: Any) -> Fill:
        o = data.get("order") if isinstance(data, dict) else None
        if not isinstance(o, dict) or (o.get("clientExtensions") or {}).get("id") != cid:
            raise TransientBrokerError("order query returned another order")
        state, fill_id = str(o.get("state")), o.get("fillingTransactionID")
        if state in _PENDING:
            raise TransientBrokerError(f"order still {state}")
        if not fill_id:
            if state == "CANCELLED":
                raise OandaOrderClosedUnfilled(f"{cid} cancelled with nothing filled")
            raise TransientBrokerError(f"order {state} without a fill transaction")
        tx = await self._read("GET", f"{self._acct}/transactions/{fill_id}")
        t = tx.get("transaction") if isinstance(tx, dict) else None
        if not isinstance(t, dict) or t.get("type") != "ORDER_FILL":
            raise TransientBrokerError("fill transaction missing or of another type")
        sym = self._by_vs.get(str(t.get("instrument")))
        if sym is None:
            raise TransientBrokerError(f"fill for unmapped instrument {t.get('instrument')}")
        if order is None:  # not sent by this process (e.g. after restart): rebuild what we can
            units = self._dec(t.get("units"))
            order = Order(cid, sym, self._classes.get(sym, AssetClass.FX),
                          Side.BUY if units > 0 else Side.SELL, abs(units), OrderType.MARKET, None,
                          "", 0.0, 0.0)
        try:
            return self._make_fill(order, self._inst[sym], t)
        except OandaUnknownStatus as e:  # e.g. no FX rate yet: let the executor retry
            raise TransientBrokerError(str(e)) from None

    def _make_fill(self, o: Order, inst: Instrument, t: dict[str, Any]) -> Fill:
        units = abs(self._dec(t.get("units")))
        if units <= 0:
            raise OandaUnknownStatus("fill with non-positive units")
        price_q = self._vwap(t)
        fee = self._dec(t.get("commission", "0")) + self._dec(t.get("guaranteedExecutionFee", "0"))
        price = self._to_base(inst.quote_ccy, price_q)
        if price is None or price <= 0:
            raise OandaUnknownStatus(f"filled, but no {inst.quote_ccy}->base rate to price it")
        try:
            ts = float(t.get("time"))  # Accept-Datetime-Format: UNIX
        except (TypeError, ValueError):
            ts = self._clock()
        return Fill(o.client_order_id, o.symbol, o.asset_class, o.side, units, price, abs(fee), ts, price_q)

    def _vwap(self, t: dict[str, Any]) -> Decimal:
        """Exact per-unit fill price: from the trade legs if given, else fullVWAP, else price."""
        legs: list[dict[str, Any]] = [x for x in (t.get("tradeOpened"), t.get("tradeReduced")) if isinstance(x, dict)]
        legs += [x for x in (t.get("tradesClosed") or []) if isinstance(x, dict)]
        if legs:
            n = sum((abs(self._dec(x.get("units"))) for x in legs), Decimal(0))
            v = sum((abs(self._dec(x.get("units"))) * self._dec(x.get("price")) for x in legs), Decimal(0))
            if n > 0 and v > 0:
                return v / n
        for k in ("fullVWAP", "price"):
            if t.get(k) is not None:
                p = self._dec(t[k])
                if p > 0:
                    return p
        raise OandaUnknownStatus("fill without a price")

    @staticmethod
    def _dec(v: Any) -> Decimal:
        try:
            d = Decimal(str(v))
        except (InvalidOperation, ValueError):
            raise OandaUnknownStatus(f"unparseable number {v!r}") from None
        if not d.is_finite():
            raise OandaUnknownStatus(f"non-finite number {v!r}")
        return d

    # ---- transport ---------------------------------------------------------------------
    async def _read(self, method: str, path: str, params: dict[str, str] | None = None) -> Any:
        """Non-order requests: safe to repeat, so an unknown outcome is just transient."""
        try:
            return await self._send(method, path, params=params)
        except OandaUnknownStatus as e:
            raise TransientBrokerError(str(e)) from None

    def _check_rate(self) -> None:
        now = self._clock()
        while self._recent and now - self._recent[0] >= 1.0:
            self._recent.popleft()
        if len(self._recent) >= self._cfg.max_requests_per_s:
            raise TransientBrokerError(f"local OANDA rate cap {self._cfg.max_requests_per_s}/s")
        self._recent.append(now)

    async def _send(self, method: str, path: str, *, params: dict[str, str] | None = None,
                    body: dict[str, Any] | None = None, is_order: bool = False) -> Any:
        self._check_rate()
        try:
            r = await self._http.request(method, path, params=params,
                                         content=None if body is None else json.dumps(body))
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as e:
            raise TransientBrokerError(f"{self._p(path)}: not sent ({type(e).__name__})") from None
        except httpx.HTTPError as e:  # sent, outcome unknown. No str(e): it may echo the URL.
            raise OandaUnknownStatus(f"{self._p(path)}: {type(e).__name__}") from None
        return self._handle(path, r, is_order)

    def _p(self, path: str) -> str:
        """Path for messages, without the account id."""
        return path.replace(self._acct, "/v3/accounts/<acct>")

    def _handle(self, path: str, r: httpx.Response, is_order: bool) -> Any:
        sc, p = r.status_code, self._p(path)
        try:
            data = r.json()
        except ValueError:
            data = None
        if sc == 429:
            self._emit("oanda_rate_limited", path=p)
            raise TransientBrokerError(f"{p}: HTTP 429 rate limited")
        if sc >= 500:
            raise OandaUnknownStatus(f"{p}: HTTP {sc}")
        if 200 <= sc < 300:
            if data is None:
                raise OandaUnknownStatus(f"{p}: HTTP {sc} with unparseable body")
            return data
        d = data if isinstance(data, dict) else {}
        rej = d.get("orderRejectTransaction") if isinstance(d.get("orderRejectTransaction"), dict) else {}
        code = str(d.get("errorCode") or rej.get("rejectReason") or "")
        msg = str(d.get("errorMessage", ""))[:_MAX_MSG]
        if is_order and code == "CLIENT_ORDER_ID_ALREADY_EXISTS":
            raise OandaUnknownStatus(f"{p}: {code} (an order with this id exists: reconcile)")
        if sc == 404 and not is_order and code in ("ORDER_DOESNT_EXIST", "NO_SUCH_ORDER", ""):
            raise BrokerOrderNotFound(f"{p}: {code or 'not found'}")
        raise OandaApiError(p, sc, code, msg)
