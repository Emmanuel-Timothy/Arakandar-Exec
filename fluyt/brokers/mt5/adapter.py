"""MetaTrader 5 broker adapter. ORDER PATH: only the OrderExecutor calls submit_order.
DEMO account unless AppConfig.is_live (the shared Mt5Session refuses a mismatched account).

Contract with the executor (fluyt.execution.broker), same shape as the OANDA adapter:
- submit_order: one TRADE_ACTION_DEAL request, filling FOK when the symbol allows it, else IOC.
  Returns the Fill. TransientBrokerError ONLY when MT5 definitely did not execute (terminal down,
  call never ran, requote / price changed / too many requests / no trade-server connection).
  BrokerError for definitive rejects (no money, market closed, invalid volume, ...).
  Mt5UnknownStatus (NOT a BrokerError) when the request may have executed: call timeout, IPC
  receive failure, retcode PLACED / ERROR / TIMEOUT / anything unrecognised. The executor then
  reconciles with get_order and never resubmits.
- get_order: searches deal + order history for this bot's magic number and the order's comment
  tag (the client id, or a hash of it when longer than MT5's 31-char comment). Fill if dealt;
  Mt5OrderClosedUnfilled if the order closed with nothing dealt; BrokerOrderNotFound once
  not_found_grace_s has passed with no trace; TransientBrokerError while not final.
- LIMIT orders are sent as marketable deals: refused (BrokerError, nothing sent) when the current
  ask/bid is already through the limit; the slippage allowance is the distance to the limit. On
  market-execution symbols the server ignores that allowance, so a fill CAN land slightly past the
  limit; that is reported (mt5_limit_breached) and the Fill is the real price.
- NETTING accounts only (one net position per symbol, like the risk gate). Hedging accounts are
  refused at start: a sell there opens a second position instead of reducing the first.
- Units: Order.qty is in base_asset units (EUR for EURUSD, oz for XAUUSD, shares for a stock CFD);
  lots = qty / trade_contract_size, rounded DOWN to volume_step (never more than approved).
- Prices from MT5 are in the symbol's profit (quote) currency, converted with to_base(); every
  Fill carries quote_price. Commission/fees are in the account currency, which start() requires
  to be the base currency. Overnight swaps are NOT fills: the risk gate's day P&L does not see them.
- get_positions(): signed net position per mapped symbol, ALL positions on those symbols
  (whatever placed them), for the reconciler's two-sided check. Do not trade the bot's symbols by
  hand on the same account: the mismatch trips the kill switch (by design).
"""
from __future__ import annotations

import asyncio
import hashlib
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_FLOOR, Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any, Protocol

from fluyt.brokers.mt5.config import Mt5Config
from fluyt.execution.broker import (
    BrokerError,
    BrokerOrderNotFound,
    TransientBrokerError,
    call_with_retry,
)
from fluyt.models import AccountState, AssetClass, Fill, Order, OrderType, Side
from fluyt.mt5 import (
    MARGIN_HEDGING,
    NOT_SENT_IPC,
    UNKNOWN_IPC,
    Mt5AccountError,
    Mt5Expired,
    Mt5NotConnected,
    Mt5Session,
    Mt5Timeout,
    last_error,
)

if TYPE_CHECKING:
    from fluyt.config import AppConfig

VENUE = "mt5"
COMMENT_MAX = 31
_CID_RE = re.compile(r"^[A-Za-z0-9_.:/-]{1,64}$")

# MT5 enum values (identical to the MetaTrader5 module constants)
ORDER_TYPE_BUY, ORDER_TYPE_SELL = 0, 1
TRADE_ACTION_DEAL, TRADE_ACTION_REMOVE = 1, 8
ORDER_FILLING_FOK, ORDER_FILLING_IOC = 0, 1
ORDER_TIME_GTC = 0
SYMBOL_FILLING_FOK, SYMBOL_FILLING_IOC = 1, 2
SYMBOL_TRADE_MODE_FULL = 4
EXEC_REQUEST, EXEC_INSTANT, EXEC_MARKET, EXEC_EXCHANGE = 0, 1, 2, 3
DEAL_TYPE_BUY, DEAL_TYPE_SELL = 0, 1
POSITION_TYPE_BUY = 0
ORDER_STATE_CANCELED, ORDER_STATE_REJECTED, ORDER_STATE_EXPIRED = 2, 5, 6
CLOSED_UNFILLED = frozenset({ORDER_STATE_CANCELED, ORDER_STATE_REJECTED, ORDER_STATE_EXPIRED})

RC_DONE, RC_DONE_PARTIAL = 10009, 10010
RC_NOT_EXECUTED = frozenset({  # definitely not executed, safe to retry
    10004,  # REQUOTE
    10020,  # PRICE_CHANGED
    10021,  # PRICE_OFF (no quotes)
    10024,  # TOO_MANY_REQUESTS
    10028,  # LOCKED
    10029,  # FROZEN
    10031,  # CONNECTION (no connection to the trade server)
})
RC_REJECTED = frozenset({  # definitive reject, nothing executed
    10006, 10007, 10013, 10014, 10015, 10016, 10017, 10018, 10019, 10022, 10023, 10025, 10026,
    10027, 10030, 10032, 10033, 10034, 10035, 10036, 10038, 10039, 10040, 10041, 10042, 10043,
    10044, 10045, 10046,
})
RC_NAMES = {10004: "REQUOTE", 10006: "REJECT", 10007: "CANCEL", 10008: "PLACED", 10011: "ERROR",
            10012: "TIMEOUT", 10013: "INVALID", 10014: "INVALID_VOLUME", 10015: "INVALID_PRICE",
            10016: "INVALID_STOPS", 10017: "TRADE_DISABLED", 10018: "MARKET_CLOSED",
            10019: "NO_MONEY", 10020: "PRICE_CHANGED", 10021: "PRICE_OFF",
            10024: "TOO_MANY_REQUESTS", 10027: "CLIENT_DISABLES_AT (Algo Trading off)",
            10030: "INVALID_FILL", 10031: "CONNECTION", 10034: "LIMIT_VOLUME",
            10040: "LIMIT_POSITIONS", 10044: "CLOSE_ONLY", 10046: "HEDGE_PROHIBITED"}

ToBase = Callable[[str, Decimal], Decimal | None]
Emit = Callable[..., None]


class Mt5UnknownStatus(Exception):
    """The order may or may not have executed. NOT a BrokerError: the executor must reconcile."""


class Mt5OrderClosedUnfilled(BrokerOrderNotFound):
    """The order exists in history but closed with nothing dealt (risk reservation released)."""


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
class SymbolRules:
    contract_size: Decimal  # base units per lot
    volume_min: Decimal
    volume_max: Decimal
    volume_step: Decimal
    point: Decimal
    filling: int  # ORDER_FILLING_FOK or ORDER_FILLING_IOC
    exec_mode: int

    @classmethod
    def parse(cls, name: str, s: Any) -> SymbolRules:
        try:
            r = cls(_d(s.trade_contract_size), _d(s.volume_min), _d(s.volume_max), _d(s.volume_step),
                    _d(s.point), _filling(int(s.filling_mode)), int(s.trade_exemode))
        except (AttributeError, TypeError, ValueError, InvalidOperation) as e:
            raise RuntimeError(f"MT5 {name}: bad symbol info ({e!r})") from None
        if min(r.contract_size, r.volume_min, r.volume_step, r.point) <= 0:
            raise RuntimeError(f"MT5 {name}: non-positive contract size / volume / point")
        return r


def _filling(flags: int) -> int:
    if flags & SYMBOL_FILLING_FOK:
        return ORDER_FILLING_FOK
    if flags & SYMBOL_FILLING_IOC:
        return ORDER_FILLING_IOC
    raise ValueError("symbol allows neither FOK nor IOC filling")


def _d(v: Any) -> Decimal:
    d = Decimal(str(v))
    if not d.is_finite():
        raise ValueError(f"non-finite {v!r}")
    return d


def comment_tag(cid: str) -> str:
    """MT5 comments hold at most 31 chars: long client ids are replaced by a stable hash."""
    if len(cid) <= COMMENT_MAX:
        return cid
    return "h" + hashlib.sha256(cid.encode()).hexdigest()[:COMMENT_MAX - 1]


def _rc(code: int) -> str:
    return f"{code} {RC_NAMES.get(code, '')}".rstrip()


@dataclass(frozen=True, slots=True)
class _Found:
    deals: list[Any]
    working: bool
    closed_state: int | None


class Mt5Broker:
    """MetaTrader 5 through a shared Mt5Session (demo unless the session is live)."""

    def __init__(self, cfg: Mt5Config, instruments: Mapping[str, Instrument], to_base: ToBase,
                 session: Mt5Session, *, base_currency: str = "USD",
                 asset_classes: Mapping[str, AssetClass] | None = None,
                 clock: Callable[[], float] = time.time, emit: Emit | None = None) -> None:
        self._inst = {k: v for k, v in instruments.items() if v.venue == VENUE}
        if not self._inst:
            raise ValueError("no instruments with venue 'mt5'")
        self._by_vs = {v.venue_symbol: k for k, v in self._inst.items()}
        self._cfg, self._to_base, self._s, self._clock = cfg, to_base, session, clock
        self._base = base_currency
        self._classes = dict(asset_classes or {})
        self._emit: Emit = emit or (lambda *a, **k: None)
        self._rules: dict[str, SymbolRules] = {}
        self._started = False
        self._sent: dict[str, tuple[Order, float, int]] = {}  # cid -> (order, send ts, order ticket)

    def __repr__(self) -> str:
        return f"Mt5Broker(live={self.is_live}, server={self._s.creds.server!r})"

    @property
    def is_live(self) -> bool:
        return self._s.is_live

    @property
    def base_url(self) -> str:
        return f"MetaTrader 5 {'REAL' if self.is_live else 'DEMO'} ({self._s.creds.server})"

    @classmethod
    def from_config(cls, app: AppConfig, instruments: Mapping[str, Instrument] | None,
                    to_base: ToBase, session: Mt5Session, **kw: Any) -> Mt5Broker:
        if app.mt5 is None:
            raise RuntimeError("config has no `mt5:` section")
        if session.is_live != app.is_live:
            raise RuntimeError("MT5 session live flag does not match the config")
        return cls(app.mt5, app.instruments if instruments is None else instruments, to_base, session,
                   base_currency=app.base_currency,
                   asset_classes={s: v.asset_class for s, v in app.risk.symbols.items()}, **kw)

    # ---- lifecycle ---------------------------------------------------------------------
    async def start(self) -> None:
        """Check the account and load symbol rules. Fails closed: no trading until done."""
        names = sorted(self._by_vs)
        quotes = {v.venue_symbol: v.quote_ccy for v in self._inst.values()}

        def load(mod: Any) -> dict[str, SymbolRules]:
            a = mod.account_info()
            if a is None:
                raise Mt5NotConnected("account_info unavailable")
            if str(a.currency) != self._base:
                raise RuntimeError(f"MT5 account currency is {a.currency!r}, config base_currency is "
                                   f"{self._base} (cent accounts are not supported)")
            if int(a.margin_mode) == MARGIN_HEDGING:
                raise RuntimeError("MT5 account uses HEDGING; Fluyt needs a NETTING account "
                                   "(one net position per symbol). Ask the broker for a netting account.")
            if not a.trade_allowed or not a.trade_expert:
                raise RuntimeError("MT5 account does not allow (automated) trading")
            t = mod.terminal_info()
            if t is None or not t.trade_allowed:
                raise RuntimeError("MT5 terminal: 'Algo Trading' is off; switch it on in the toolbar")
            rules: dict[str, SymbolRules] = {}
            for n in names:
                if not mod.symbol_select(n, True):
                    raise RuntimeError(f"MT5 symbol {n} not available on this account")
                s = mod.symbol_info(n)
                if s is None:
                    raise RuntimeError(f"MT5 symbol {n}: no symbol info")
                if str(s.currency_profit) != quotes[n]:
                    raise RuntimeError(f"MT5 {n} is quoted in {s.currency_profit}, config quote_ccy "
                                       f"is {quotes[n]}")
                if int(s.trade_mode) != SYMBOL_TRADE_MODE_FULL:
                    raise RuntimeError(f"MT5 {n}: trading is restricted (trade_mode {s.trade_mode})")
                try:
                    rules[n] = SymbolRules.parse(n, s)
                except ValueError as e:
                    raise RuntimeError(f"MT5 {n}: {e}") from None
            return rules

        async def attempt() -> dict[str, SymbolRules]:
            try:
                return await self._s.run(load, self._cfg.call_timeout_s * 4)
            except (Mt5NotConnected, Mt5Timeout, Mt5Expired) as e:
                raise TransientBrokerError(str(e)) from None
            except Mt5AccountError as e:
                raise RuntimeError(str(e)) from None

        self._rules = await call_with_retry(
            attempt, timeout=self._cfg.call_timeout_s * 5, retries=self._cfg.startup_retries,
            backoff_base=1.0, backoff_max=10.0, retry_on_timeout=True)
        self._started = True
        self._emit("mt5_started", live=self.is_live, symbols=names)

    async def close(self) -> None:
        """Nothing to do: the shared terminal session is closed by its owner (FeedManager.stop)."""

    # ---- Broker protocol ---------------------------------------------------------------
    async def submit_order(self, order: Order) -> Fill:
        cid = order.client_order_id
        if not self._started:
            raise BrokerError("mt5 adapter not started")
        inst = self._inst.get(order.symbol)
        if inst is None:
            raise BrokerError(f"{order.symbol} is not mapped to mt5")
        if not _CID_RE.fullmatch(cid):
            raise BrokerError(f"client_order_id {cid!r} invalid for MT5")
        if cid in self._sent:
            raise BrokerError("client_order_id already sent by this process")
        vs = inst.venue_symbol
        r = self._rules[vs]
        lots = self._lots(order, r, vs)
        limit_q = self._limit_quote(order, inst)
        req: dict[str, Any] = {
            "action": TRADE_ACTION_DEAL, "symbol": vs, "volume": float(lots),
            "type": ORDER_TYPE_BUY if order.side is Side.BUY else ORDER_TYPE_SELL,
            "magic": self._cfg.magic, "comment": comment_tag(cid),
            "type_time": ORDER_TIME_GTC, "type_filling": r.filling,
        }
        buy = order.side is Side.BUY

        def send(mod: Any) -> tuple[str, Any, Any]:
            tick = mod.symbol_info_tick(vs)
            bid, ask = (_d(tick.bid), _d(tick.ask)) if tick is not None else (Decimal(0), Decimal(0))
            if bid <= 0 or ask <= 0:
                return "noprice", None, None
            px = ask if buy else bid
            dev = self._cfg.deviation_points
            if limit_q is not None:
                room = (limit_q - ask) if buy else (bid - limit_q)
                if room < 0:
                    return "through", px, None
                dev = int((room / r.point).to_integral_value(rounding=ROUND_FLOOR))
            res = mod.order_send({**req, "price": float(px), "deviation": dev})
            if res is None:
                return "none", last_error(mod), None
            deal = None
            if int(res.retcode) in (RC_DONE, RC_DONE_PARTIAL) and int(res.deal or 0) > 0:
                deal = self._find_deal(mod, int(res.deal))
            return "sent", res, deal

        self._sent[cid] = (order, self._clock(), 0)
        try:
            kind, res, deal = await self._s.run(send, self._cfg.call_timeout_s)
        except (Mt5Expired, Mt5NotConnected) as e:
            del self._sent[cid]  # never ran / nothing sent: executor may retry with the same id
            raise TransientBrokerError(f"MT5: not sent ({e})") from None
        except Mt5AccountError as e:
            del self._sent[cid]
            raise BrokerError(str(e)) from None
        except Mt5Timeout as e:
            raise Mt5UnknownStatus(str(e)) from None
        if kind in ("noprice", "through"):
            del self._sent[cid]
            what = "no price from the terminal" if kind == "noprice" else f"market {res} is through the limit"
            raise BrokerError(f"{vs}: {what}; not sent")
        if kind == "none":
            code, msg = res
            if code in NOT_SENT_IPC:
                self._s.reset()
                del self._sent[cid]
                raise TransientBrokerError(f"MT5 order_send not sent ({code} {msg})")
            if code in UNKNOWN_IPC:
                self._s.reset()
                raise Mt5UnknownStatus(f"MT5 order_send outcome unknown ({code} {msg})")
            del self._sent[cid]
            raise BrokerError(f"MT5 order_send refused ({code} {msg})")
        rc = int(res.retcode)
        self._sent[cid] = (order, self._sent[cid][1], int(getattr(res, "order", 0) or 0))
        if rc in (RC_DONE, RC_DONE_PARTIAL):
            return self._fill_from_send(order, inst, res, deal, limit_q)
        msg = f"MT5 {_rc(rc)}: {str(getattr(res, 'comment', ''))[:100]}"
        if rc in RC_NOT_EXECUTED:
            del self._sent[cid]
            raise TransientBrokerError(msg)
        if rc in RC_REJECTED:
            raise BrokerError(msg)
        raise Mt5UnknownStatus(msg)  # PLACED / ERROR / TIMEOUT / unrecognised: reconcile

    async def get_order(self, client_order_id: str) -> Fill | None:
        sent = self._sent.get(client_order_id)
        order, sent_ts, ticket = sent if sent else (None, None, 0)
        now = self._clock()
        since = (sent_ts if sent_ts is not None else now - self._cfg.history_lookback_days * 86400)
        deadline = sent_ts + self._cfg.not_found_grace_s if sent_ts is not None else 0.0
        tag, magic = comment_tag(client_order_id), self._cfg.magic
        waited = 0.0
        while True:
            found = await self._query(tag, magic, ticket, since)
            if found.deals:
                return self._fill_from_deals(client_order_id, order, found.deals)
            if found.working:
                raise TransientBrokerError("order still working at MT5")
            if found.closed_state is not None:
                if found.closed_state in CLOSED_UNFILLED:
                    raise Mt5OrderClosedUnfilled(f"{client_order_id} closed with nothing dealt "
                                                 f"(state {found.closed_state})")
                raise TransientBrokerError(f"order state {found.closed_state} but no deal yet")
            remaining = deadline - self._clock()
            if remaining <= 0:
                raise BrokerOrderNotFound(f"MT5 has no order or deal for {client_order_id}")
            budget = self._cfg.reconcile_max_wait_s - waited
            if budget <= 0:
                raise TransientBrokerError("order not visible yet; grace period not over")
            step = min(remaining, budget, 0.25)
            await asyncio.sleep(step)
            waited += step

    async def cancel_all(self) -> None:
        """Remove this bot's pending orders (magic number). Deals never rest: a backstop only.
        Orders placed by hand or by other EAs are left alone."""
        magic = self._cfg.magic

        def cancel(mod: Any) -> int:
            orders = mod.orders_get()
            if orders is None:
                code, msg = last_error(mod)
                raise TransientBrokerError(f"orders_get failed ({code} {msg})")
            failed = 0
            for o in orders:
                if int(o.magic) != magic:
                    continue
                res = mod.order_send({"action": TRADE_ACTION_REMOVE, "order": int(o.ticket)})
                if res is None or int(res.retcode) not in (RC_DONE, RC_DONE_PARTIAL):
                    failed += 1
            return failed

        failed = await self._run_read(cancel)
        if failed:
            raise TransientBrokerError(f"cancel_all failed for {failed} order(s)")

    # ---- PositionSource (reconciler two-sided check) -------------------------------------
    def position_symbols(self) -> set[str]:
        return set(self._inst)

    async def get_positions(self) -> dict[str, Decimal]:
        """Signed net position (base units) for EVERY mapped symbol, 0 when flat."""
        rules = dict(self._rules)

        def read(mod: Any) -> dict[str, Decimal]:
            ps = mod.positions_get()
            if ps is None:
                code, msg = last_error(mod)
                raise TransientBrokerError(f"positions_get failed ({code} {msg})")
            out = {sym: Decimal(0) for sym in self._inst}
            for p in ps:
                sym = self._by_vs.get(str(p.symbol))
                if sym is None:
                    continue
                r = rules.get(str(p.symbol))
                if r is None:
                    raise TransientBrokerError("symbol rules not loaded")
                sign = 1 if int(p.type) == POSITION_TYPE_BUY else -1
                out[sym] += sign * _d(p.volume) * r.contract_size
            return out

        return await self._run_read(read)

    # ---- AccountSource (risk.leverage, margin alerts) -------------------------------------
    async def get_account(self) -> AccountState:
        """Equity, used margin and margin level (account currency = base, checked at start).
        margin_level is 0 in MT5 when no margin is used: reported as None. The stop-out level is
        given only when the broker states it in percent (margin_so_mode 0)."""
        now = self._clock()

        def read(mod: Any) -> AccountState:
            a = mod.account_info()
            if a is None:
                code, msg = last_error(mod)
                raise TransientBrokerError(f"account_info failed ({code} {msg})")
            if str(a.currency) != self._base:
                raise BrokerError(f"MT5 account currency changed to {a.currency!r}")
            margin = _d(a.margin)
            level = _d(a.margin_level) if margin > 0 and float(a.margin_level) > 0 else None
            so = _d(a.margin_so_so) if int(getattr(a, "margin_so_mode", 1)) == 0 else None
            return AccountState(_d(a.equity), margin, now, level, so)

        return await self._run_read(read)

    # ---- helpers ------------------------------------------------------------------------
    def _lots(self, o: Order, r: SymbolRules, vs: str) -> Decimal:
        if o.qty <= 0 or not o.qty.is_finite():
            raise BrokerError("qty must be > 0")
        lots = (o.qty / r.contract_size / r.volume_step).to_integral_value(rounding=ROUND_FLOOR) * r.volume_step
        if lots <= 0 or lots < r.volume_min:
            raise BrokerError(f"qty {o.qty} below the MT5 minimum for {vs} (min {r.volume_min} lot "
                              f"= {r.volume_min * r.contract_size} units, step {r.volume_step} lot)")
        if r.volume_max > 0 and lots > r.volume_max:
            raise BrokerError(f"qty {o.qty} above the MT5 maximum {r.volume_max} lots for {vs}")
        return lots

    def _limit_quote(self, o: Order, inst: Instrument) -> Decimal | None:
        if o.order_type is OrderType.MARKET:
            return None
        if o.limit_price is None or not o.limit_price.is_finite() or o.limit_price <= 0:
            raise BrokerError("limit order needs a positive limit_price")
        rate = self._to_base(inst.quote_ccy, Decimal(1))
        if rate is None or not rate.is_finite() or rate <= 0:
            raise BrokerError(f"no {inst.quote_ccy}->base rate to convert the limit price; not sent")
        return o.limit_price / rate

    def _find_deal(self, mod: Any, ticket: int) -> Any:
        now = datetime.now(UTC)
        deals = mod.history_deals_get(now - timedelta(days=1), now + timedelta(days=2))
        for d in deals or ():
            if int(d.ticket) == ticket:
                return d
        return None

    async def _query(self, tag: str, magic: int, ticket: int, since: float) -> _Found:
        frm = datetime.fromtimestamp(since, UTC) - timedelta(days=1)  # server-time slack

        def q(mod: Any) -> _Found:
            to = datetime.now(UTC) + timedelta(days=2)
            deals = mod.history_deals_get(frm, to)
            hist = mod.history_orders_get(frm, to)
            live = mod.orders_get()
            if deals is None or hist is None or live is None:
                code, msg = last_error(mod)
                raise TransientBrokerError(f"MT5 history unavailable ({code} {msg})")

            def mine(x: Any, order_field: str) -> bool:
                if int(x.magic) != magic:
                    return False
                return str(x.comment) == tag or (ticket > 0 and int(getattr(x, order_field)) == ticket)

            ds = [d for d in deals if int(d.type) in (DEAL_TYPE_BUY, DEAL_TYPE_SELL) and mine(d, "order")]
            working = any(mine(o, "ticket") for o in live)
            states = [int(o.state) for o in hist if mine(o, "ticket")]
            return _Found(ds, working, states[-1] if states else None)

        return await self._run_read(q)

    async def _run_read(self, fn: Callable[[Any], Any]) -> Any:
        """Reads are safe to repeat: every session failure is transient."""
        try:
            return await self._s.run(fn, self._cfg.call_timeout_s)
        except (Mt5NotConnected, Mt5Timeout, Mt5Expired) as e:
            raise TransientBrokerError(f"MT5: {e}") from None
        except Mt5AccountError as e:
            raise BrokerError(str(e)) from None

    def _fill_from_send(self, o: Order, inst: Instrument, res: Any, deal: Any,
                        limit_q: Decimal | None) -> Fill:
        vs = inst.venue_symbol
        r = self._rules[vs]
        try:
            vol = _d(deal.volume if deal is not None else res.volume)
            price_q = _d(deal.price if deal is not None else res.price)
        except (AttributeError, ValueError, InvalidOperation):
            raise Mt5UnknownStatus("deal without a readable volume/price") from None
        if vol <= 0 or price_q <= 0:
            raise Mt5UnknownStatus("done, but volume/price not reported: reconcile")
        fee = Decimal(0)
        if deal is not None:
            fee = abs(_d(deal.commission) + _d(getattr(deal, "fee", 0)))
        else:
            self._emit("mt5_fee_unknown", client_order_id=o.client_order_id, deal=int(res.deal))
        if limit_q is not None and ((o.side is Side.BUY and price_q > limit_q)
                                    or (o.side is Side.SELL and price_q < limit_q)):
            self._emit("mt5_limit_breached", client_order_id=o.client_order_id,
                       limit=str(limit_q), price=str(price_q))
        return self._fill(o, inst, vol * r.contract_size, price_q, fee, self._clock())

    def _fill_from_deals(self, cid: str, order: Order | None, deals: list[Any]) -> Fill:
        syms = {str(d.symbol) for d in deals}
        if len(syms) != 1 or next(iter(syms)) not in self._by_vs:
            raise TransientBrokerError(f"deals for {cid} on unexpected symbols {sorted(syms)}")
        vs = next(iter(syms))
        sym, r = self._by_vs[vs], self._rules.get(vs)
        if r is None:
            raise TransientBrokerError("symbol rules not loaded")
        sides = {int(d.type) for d in deals}
        if len(sides) != 1:
            raise TransientBrokerError(f"deals for {cid} on both sides")
        side = Side.BUY if sides == {DEAL_TYPE_BUY} else Side.SELL
        try:
            vol = sum((_d(d.volume) for d in deals), Decimal(0))
            notional = sum((_d(d.volume) * _d(d.price) for d in deals), Decimal(0))
            fee = abs(sum((_d(d.commission) + _d(getattr(d, "fee", 0)) for d in deals), Decimal(0)))
        except (AttributeError, ValueError, InvalidOperation):
            raise TransientBrokerError("unreadable deal") from None
        if vol <= 0 or notional <= 0:
            raise TransientBrokerError("deal with non-positive volume/price")
        qty = vol * r.contract_size
        if order is None:  # not sent by this process (restart): rebuild what we can
            order = Order(cid, sym, self._classes.get(sym, AssetClass.FX), side, qty,
                          OrderType.MARKET, None, "", 0.0, 0.0)
        try:  # deal times are broker SERVER time (not UTC): stamp with the local clock
            return self._fill(order, self._inst[sym], qty, notional / vol, fee, self._clock())
        except Mt5UnknownStatus as e:  # e.g. no FX rate yet: let the executor retry
            raise TransientBrokerError(str(e)) from None

    def _fill(self, o: Order, inst: Instrument, qty: Decimal, price_q: Decimal, fee: Decimal,
              ts: float) -> Fill:
        price = self._to_base(inst.quote_ccy, price_q)
        if price is None or price <= 0:
            raise Mt5UnknownStatus(f"dealt, but no {inst.quote_ccy}->base rate to price it")
        return Fill(o.client_order_id, o.symbol, o.asset_class, o.side, qty, price, fee, ts, price_q)
