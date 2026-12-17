"""Binance USD-M perpetual futures adapter (REST, HMAC-SHA256). ORDER PATH: only the OrderExecutor
calls submit_order / cancel_all; the reconciler calls get_order, get_positions,
get_account and get_liquidation_prices.

Shares signing, clock sync, rate-limit budget, error classification and the get_order reconcile
loop with the spot adapter (fluyt.brokers.binance.adapter.BinanceRestBase). Same executor contract:
- submit_order: MARKET or LIMIT+IOC. TransientBrokerError ONLY when Binance definitely did not
  accept the order; BrokerError for definitive rejects (incl. margin insufficient -2019, reduceOnly
  rejected -2022, IOC expired with nothing filled); BinanceUnknownStatus (NOT a BrokerError) when
  the order may exist (5xx, -1006/-1007, timeouts, market order still NEW) -> executor reconciles.
- client_order_id is newClientOrderId; sent at most once per process.

Account setup enforced at start() (refuses to trade otherwise):
- One-way position mode (dualSidePosition false) and single-asset margin mode. The adapter never
  switches these account-wide modes itself: it stops with a message saying what to change.
- Every mapped symbol: ISOLATED margin and leverage = risk.symbols.<SYM>.leverage (<= the adapter's
  max_leverage). Isolated: a liquidation can only take that symbol's margin, never the account.

Shorts: Order.qty is base-asset units (BTC). A SELL with no long position opens/extends a short.
reduceOnly=true is sent whenever the order only shrinks the adapter's view of the position (seeded
from positionRisk at start, updated by every fill and position read), so an exit can never open a
position in the other direction even if the bot's view is stale. Flips go as one plain order.
Prices/fees come in the quote currency (USDT) and are converted with to_base (fail closed).
"""
from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import replace
from functools import partial
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from typing import TYPE_CHECKING, Any

import httpx

from fluyt.brokers.binance.adapter import (
    _CID_RE,
    BinanceApiError,
    BinanceOrderClosedUnfilled,
    BinanceRestBase,
    BinanceUnknownStatus,
    Emit,
    Instrument,
    SymbolRules,
    ToBase,
    _fmt,
    _round,
)
from fluyt.brokers.binance_futures.config import BinanceFuturesConfig
from fluyt.execution.broker import BrokerError, TransientBrokerError, call_with_retry
from fluyt.models import AccountState, AssetClass, Fill, Order, OrderType, Side

if TYPE_CHECKING:
    from fluyt.config import AppConfig

MAINNET_URL = "https://fapi.binance.com"
TESTNET_URL = "https://demo-fapi.binance.com"  # Binance futures testnet (demo trading) REST
VENUE = "binance_futures"
ENV_LIVE = ("BINANCE_FUTURES_API_KEY", "BINANCE_FUTURES_API_SECRET")
ENV_TESTNET = ("BINANCE_FUTURES_TESTNET_API_KEY", "BINANCE_FUTURES_TESTNET_API_SECRET")

_WORKING = frozenset({"NEW", "PARTIALLY_FILLED"})
_TERMINAL = frozenset({"FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"})
_NO_NEED_MARGIN_TYPE = -4046  # "No need to change margin type."
ZERO = Decimal(0)


class BinanceFuturesBroker(BinanceRestBase):
    """Binance USD-M perpetuals. Testnet unless constructed with live=True."""

    VENUE = VENUE
    MAINNET_URL = MAINNET_URL
    TESTNET_URL = TESTNET_URL
    ENV_LIVE = ENV_LIVE
    ENV_TESTNET = ENV_TESTNET
    CONFIG_SECTION = "binance_futures"
    TIME_PATH = "/fapi/v1/time"
    ORDER_PATH = "/fapi/v1/order"
    ORDER_QUERY_WEIGHT = 1

    def __init__(self, cfg: BinanceFuturesConfig, instruments: Mapping[str, Instrument],
                 to_base: ToBase, api_key: str, api_secret: str, *, live: bool,
                 leverage: Mapping[str, int],
                 transport: httpx.AsyncBaseTransport | None = None,
                 clock: Callable[[], float] = time.time, emit: Emit | None = None) -> None:
        super().__init__(cfg, instruments, to_base, api_key, api_secret, live=live,
                         transport=transport, clock=clock, emit=emit)
        self._fcfg = cfg
        by_vs: dict[str, str] = {}
        for sym, inst in self._inst.items():
            if inst.venue_symbol in by_vs:
                raise ValueError(f"{sym} and {by_vs[inst.venue_symbol]} both map to {inst.venue_symbol}: "
                                 "one internal symbol per perpetual")
            by_vs[inst.venue_symbol] = sym
        self._sym_of = by_vs  # venue symbol -> internal symbol
        quotes = {i.quote_ccy for i in self._inst.values()}
        if len(quotes) != 1:
            raise ValueError(f"all {VENUE} instruments must share one margin currency, got {sorted(quotes)}")
        self._margin_ccy = quotes.pop()
        self._lev: dict[str, int] = {}
        for sym, inst in self._inst.items():
            lev = leverage.get(sym)
            if lev is None:
                raise ValueError(f"{sym}: set risk.symbols.{sym}.leverage for {VENUE}")
            if not 1 <= lev <= cfg.max_leverage:
                raise ValueError(f"{sym}: leverage {lev} outside 1..{cfg.max_leverage} "
                                 f"(binance_futures.max_leverage)")
            self._lev[inst.venue_symbol] = lev
        self._pos: dict[str, Decimal] = {}  # venue symbol -> signed qty (reduceOnly decisions)
        self._pos_version = 0  # bumped on every fill applied to _pos
        self._applied: set[str] = set()  # cids whose fill is already in _pos
        self._inflight = 0

    @classmethod
    def from_config(cls, app: AppConfig, instruments: Mapping[str, Instrument] | None,
                    to_base: ToBase, env: Mapping[str, str] | None = None,
                    **kw: Any) -> BinanceFuturesBroker:
        lev = {s: v.leverage for s, v in app.risk.symbols.items() if v.leverage is not None}
        return super().from_config(app, instruments, to_base, env, leverage=lev, **kw)

    # ---- lifecycle ---------------------------------------------------------------------
    async def start(self) -> None:
        """Clock, symbol rules, account mode checks, isolated margin + leverage per symbol, seed
        positions. Fails closed: nothing can be sent until all of it succeeded."""
        r = dict(timeout=self._cfg.http_timeout_s + self._cfg.connect_timeout_s,
                 retries=self._cfg.startup_retries, backoff_base=0.5, backoff_max=5.0,
                 retry_on_timeout=True)

        async def retry(fn: Callable[[], Any]) -> Any:
            return await call_with_retry(fn, **r)  # type: ignore[arg-type]

        await retry(self._sync_time)
        info = await retry(lambda: self._read("GET", "/fapi/v1/exchangeInfo", None, weight=1))
        by_sym = {s.get("symbol"): s for s in info.get("symbols", [])}
        rules: dict[str, SymbolRules] = {}
        for sym, inst in sorted(self._inst.items()):
            s = by_sym.get(inst.venue_symbol)
            if s is None:
                raise RuntimeError(f"Binance futures does not list {inst.venue_symbol}")
            if s.get("contractType") != "PERPETUAL":
                raise RuntimeError(f"{inst.venue_symbol} is {s.get('contractType')}, not a perpetual")
            if (s.get("quoteAsset"), s.get("baseAsset")) != (inst.quote_ccy, inst.base_asset):
                raise RuntimeError(f"{sym}: instrument says {inst.base_asset}/{inst.quote_ccy}, Binance lists "
                                   f"{inst.venue_symbol} as {s.get('baseAsset')}/{s.get('quoteAsset')}")
            rule = SymbolRules.parse(s)
            mn: dict[str, Any] = next((f for f in s.get("filters", []) if f.get("filterType") == "MIN_NOTIONAL"), {})
            rules[inst.venue_symbol] = replace(rule, min_notional=Decimal(str(mn.get("notional", "0"))))
        self._rules = rules
        self._set_limiters(info)

        dual = await retry(lambda: self._read("GET", "/fapi/v1/positionSide/dual", None,
                                              signed=True, weight=30))
        if dual.get("dualSidePosition") is not False:
            raise RuntimeError("Binance futures account is in Hedge Mode: switch it to One-way Mode "
                               "(Futures > Preferences > Position Mode) and restart")
        multi = await retry(lambda: self._read("GET", "/fapi/v1/multiAssetsMargin", None,
                                               signed=True, weight=30))
        if multi.get("multiAssetsMargin") is not False:
            raise RuntimeError("Binance futures account is in Multi-Assets Mode: switch it to "
                               "Single-Asset Mode (needed for isolated margin) and restart")
        for vs in sorted(self._lev):
            await retry(partial(self._set_isolated, vs))
            got = await retry(partial(self._read, "POST", "/fapi/v1/leverage",
                                      {"symbol": vs, "leverage": str(self._lev[vs])}, signed=True, weight=1))
            if int(got.get("leverage", -1)) != self._lev[vs]:
                raise RuntimeError(f"{vs}: Binance set leverage {got.get('leverage')}, wanted {self._lev[vs]}")
            self._emit("binance_futures_leverage", symbol=vs, leverage=self._lev[vs],
                       max_notional=str(got.get("maxNotionalValue")))
        rows = await retry(self._position_rows)
        self._pos = self._net(rows)
        self._started = True
        self._emit("binance_futures_started", live=self._live, symbols=sorted(self._lev),
                   positions={k: str(v) for k, v in self._pos.items() if v})

    async def _set_isolated(self, vs: str) -> None:
        try:
            await self._read("POST", "/fapi/v1/marginType", {"symbol": vs, "marginType": "ISOLATED"},
                             signed=True, weight=1)
        except BinanceApiError as e:
            if e.code != _NO_NEED_MARGIN_TYPE:  # e.g. -4048: open position/orders in cross margin
                raise RuntimeError(f"{vs}: cannot set ISOLATED margin ({e}); close the position or "
                                   "switch it to Isolated in the Binance UI") from None

    # ---- Broker protocol ---------------------------------------------------------------
    async def submit_order(self, order: Order) -> Fill:
        cid = order.client_order_id
        if not self._started:
            raise BrokerError("binance futures adapter not started")
        inst = self._inst.get(order.symbol)
        if inst is None:
            raise BrokerError(f"{order.symbol} is not mapped to {VENUE}")
        if not _CID_RE.fullmatch(cid):
            raise BrokerError(f"client_order_id {cid!r} invalid for Binance (1-36 of [.A-Za-z0-9:/_-])")
        if cid in self._sent:
            raise BrokerError("client_order_id already sent; never resubmitted")
        params = self._order_params(order, inst)
        self._sent[cid] = (order, 0.0)
        self._inflight += 1
        try:
            try:
                data = await self._send("POST", self.ORDER_PATH, params, signed=True, weight=1,
                                        is_order=True, on_sign=lambda ts: self._mark_sent(order, ts))
            except TransientBrokerError:
                del self._sent[cid]  # definitely not accepted: executor may retry with the same id
                raise
            if not isinstance(data, dict) or data.get("clientOrderId") != cid:
                raise BinanceUnknownStatus("order response missing or for another clientOrderId")
            status = str(data.get("status"))
            if status in _WORKING:  # market order not matched yet, or IOC mid-flight
                raise BinanceUnknownStatus(f"order still {status}")
            if self._dec(data.get("executedQty")) <= 0:
                raise BrokerError(f"order {status} with nothing filled")
            return await self._fill(order, inst, data)
        finally:
            self._inflight -= 1

    async def cancel_all(self) -> None:
        """Cancel open orders on every mapped symbol. Orders are IOC/market: a backstop only."""
        errors: list[BaseException] = []
        for vs in sorted(self._lev):
            try:
                await self._read("DELETE", "/fapi/v1/allOpenOrders", {"symbol": vs}, signed=True, weight=1)
            except BrokerError as e:
                errors.append(e)
        if errors:
            raise TransientBrokerError(f"cancel_all failed for {len(errors)} symbol(s): {errors[0]}")

    # ---- positions and margin (PositionSource / AccountSource / LiquidationSource) --------------------------
    def position_symbols(self) -> list[str]:
        return sorted(self._inst)

    async def get_positions(self) -> dict[str, Decimal]:
        """Signed net position per mapped internal symbol (+ long, - short). Read-only."""
        rows = await self._position_rows()
        return {self._sym_of[vs]: q for vs, q in self._refresh(rows).items()}

    async def get_account(self) -> AccountState:
        """Futures wallet equity (totalMarginBalance), maintenance margin and margin level, in base
        currency, for the risk gate's effective-leverage cap (risk.leverage). Margin level =
        equity / maintenance margin: Binance liquidates at 100%. (Isolated positions can also
        liquidate one by one earlier; get_liquidation_prices covers that.)"""
        acct = await self._read("GET", "/fapi/v3/account", None, signed=True, weight=5)
        if not isinstance(acct, dict) or "totalMarginBalance" not in acct:
            raise TransientBrokerError("account response without totalMarginBalance")
        try:
            eq_q = self._dec(acct["totalMarginBalance"])
            mm_q = self._dec(acct.get("totalMaintMargin", "0"))
        except BinanceUnknownStatus as e:
            raise TransientBrokerError(f"unparseable account: {e}") from None
        equity, mm = self._to_base(self._margin_ccy, eq_q), self._to_base(self._margin_ccy, mm_q)
        if equity is None or mm is None:
            raise TransientBrokerError(f"no {self._margin_ccy}->base rate for account equity")
        level = equity / mm * 100 if mm > 0 else None
        return AccountState(equity, mm, self._clock(), level, Decimal(100))

    async def get_liquidation_prices(self) -> dict[str, Decimal]:
        """Exchange liquidation price (base currency) per open position. Also refreshes the
        reduceOnly position view. No FX rate -> TransientBrokerError."""
        rows = await self._position_rows()
        self._refresh(rows)
        out: dict[str, Decimal] = {}
        try:
            for p in rows:
                px = self._dec(p.get("liquidationPrice", "0"))
                if self._dec(p.get("positionAmt", "0")) == 0 or px <= 0:
                    continue
                b = self._to_base(self._margin_ccy, px)
                if b is None:
                    raise TransientBrokerError(f"no {self._margin_ccy}->base rate for liquidation price")
                out[self._sym_of[str(p["symbol"])]] = b
        except (KeyError, TypeError, BinanceUnknownStatus) as e:
            raise TransientBrokerError(f"unparseable positions: {e!r}") from None
        return out

    async def _position_rows(self) -> list[dict[str, Any]]:
        data = await self._read("GET", "/fapi/v3/positionRisk", None, signed=True, weight=5)
        if not isinstance(data, list):
            raise TransientBrokerError("positionRisk response is not a list")
        return [p for p in data if isinstance(p, dict) and p.get("symbol") in self._sym_of]

    def _net(self, rows: list[dict[str, Any]]) -> dict[str, Decimal]:
        out = dict.fromkeys(self._lev, ZERO)
        try:
            for p in rows:  # one-way: one row per symbol (positionSide BOTH); summing is safe anyway
                out[str(p["symbol"])] += self._dec(p["positionAmt"])
        except (KeyError, TypeError, BinanceUnknownStatus) as e:
            raise TransientBrokerError(f"unparseable positions: {e!r}") from None
        return out

    def _refresh(self, rows: list[dict[str, Any]]) -> dict[str, Decimal]:
        """Parse positions and adopt them as the reduceOnly view, unless an order ran meanwhile
        (then the read may predate a fill the view already has)."""
        version = self._pos_version
        net = self._net(rows)
        if not self._inflight and version == self._pos_version:
            self._pos = dict(net)
        return net

    def _apply(self, cid: str, vs: str, side: Side, qty: Decimal) -> None:
        if cid in self._applied:
            return
        self._applied.add(cid)
        self._pos[vs] = self._pos.get(vs, ZERO) + side.sign * qty
        self._pos_version += 1

    # ---- order building / parsing -----------------------------------------------------
    def reduces(self, o: Order) -> bool:
        """True if the order only shrinks the current position (sent with reduceOnly=true)."""
        vs = self._inst[o.symbol].venue_symbol
        pos = self._pos.get(vs, ZERO)
        return pos != 0 and (pos > 0) != (o.side is Side.BUY) and o.qty <= abs(pos)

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
        reduce = o.reduce_only or self.reduces(o)
        p = {"symbol": vs, "side": "BUY" if o.side is Side.BUY else "SELL",
             "newClientOrderId": o.client_order_id, "newOrderRespType": "RESULT", "quantity": _fmt(qty)}
        if reduce:
            p["reduceOnly"] = "true"
        if o.order_type is OrderType.MARKET:
            p["type"] = "MARKET"
            return p
        if o.limit_price is None or not o.limit_price.is_finite() or o.limit_price <= 0:
            raise BrokerError("limit order needs a positive limit_price")
        rate = self._to_base(inst.quote_ccy, Decimal(1))
        if rate is None or not rate.is_finite() or rate <= 0:
            raise BrokerError(f"no {inst.quote_ccy}->base rate to convert limit price; not sent")
        px = _round(o.limit_price / rate, r.tick, ROUND_FLOOR if o.side is Side.BUY else ROUND_CEILING)
        if px <= 0 or (r.min_price > 0 and px < r.min_price) or (r.max_price > 0 and px > r.max_price):
            raise BrokerError(f"limit price {px} outside Binance range for {vs}")
        if not reduce and r.min_notional > 0 and px * qty < r.min_notional:  # reduceOnly is exempt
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
        if order is None:  # not sent by this process (e.g. after restart): rebuild what we can
            order = Order(cid, sym, AssetClass.CRYPTO, Side.BUY if data.get("side") == "BUY" else Side.SELL,
                          self._dec(data.get("origQty")), OrderType.MARKET, None, "", 0.0, 0.0)
        try:
            return await self._fill(order, inst, data)
        except BinanceUnknownStatus as e:  # e.g. no FX rate yet: let the executor retry
            raise TransientBrokerError(str(e)) from None

    async def _fill(self, o: Order, inst: Instrument, data: dict[str, Any]) -> Fill:
        executed = self._dec(data.get("executedQty"))
        quote = self._dec(data.get("cumQuote"))
        if executed <= 0 or quote <= 0:
            raise BinanceUnknownStatus("fill with non-positive qty or quote amount")
        fee = await self._fee(o, inst, data, executed, quote)
        price = self._to_base(inst.quote_ccy, quote / executed)
        if price is None or fee is None or price <= 0:
            raise BinanceUnknownStatus(f"filled, but no {inst.quote_ccy}->base rate to price it")
        try:
            ts = float(data.get("updateTime")) / 1000  # type: ignore[arg-type]
        except (TypeError, ValueError):
            ts = self._clock()
        side = Side.BUY if data.get("side", "BUY" if o.side is Side.BUY else "SELL") == "BUY" else Side.SELL
        self._apply(o.client_order_id, inst.venue_symbol, side, executed)
        return Fill(o.client_order_id, o.symbol, o.asset_class, side, executed, price, fee, ts)

    async def _fee(self, o: Order, inst: Instrument, data: dict[str, Any], executed: Decimal,
                   quote: Decimal) -> Decimal | None:
        """Commission in base currency from the order's trades; estimated from taker_fee_rate if
        the trades cannot be read (the fill itself is certain; only P&L accuracy suffers)."""
        try:
            trades = await self._read("GET", "/fapi/v1/userTrades", {
                "symbol": inst.venue_symbol, "orderId": str(data.get("orderId"))}, signed=True, weight=5)
            if not isinstance(trades, list) or sum(
                    (self._dec(t["qty"]) for t in trades), ZERO) != executed:
                raise TransientBrokerError("trades do not add up to the executed quantity yet")
            total = ZERO
            for t in trades:
                c, asset = self._dec(t["commission"]), str(t["commissionAsset"])
                conv = c if c == 0 else self._to_base(asset, c)
                if conv is None:
                    raise TransientBrokerError(f"no {asset}->base rate for the fee")
                total += conv
            return total
        except (BrokerError, KeyError, TypeError, BinanceUnknownStatus) as e:
            est = quote * self._fcfg.taker_fee_rate
            self._emit("binance_futures_fee_estimated", cid=o.client_order_id, error=str(e)[:200],
                       estimate=str(est), asset=inst.quote_ccy)
            return self._to_base(inst.quote_ccy, est)
