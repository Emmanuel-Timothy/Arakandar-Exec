"""MT5 adapter + session against an in-memory MetaTrader5 stand-in (the real one is Windows-only)."""
from __future__ import annotations

import asyncio
from decimal import Decimal as D
from typing import Any

import pytest

from fluyt.brokers.mt5 import Mt5Broker, Mt5Config, Mt5UnknownStatus
from fluyt.brokers.mt5.adapter import Mt5OrderClosedUnfilled, comment_tag
from fluyt.execution.broker import BrokerError, BrokerOrderNotFound, TransientBrokerError
from fluyt.instruments import Instrument
from fluyt.models import AssetClass, Order, OrderType, Side
from fluyt.mt5 import Mt5AccountError, Mt5Session, credentials
from tests.brokers.fake_mt5 import ENV, LOGIN, PASSWORD, SERVER, FakeMt5

INST = {
    "EURUSD": Instrument(venue="mt5", venue_symbol="EURUSD", base_asset="EUR", quote_ccy="USD"),
    "USDJPY": Instrument(venue="mt5", venue_symbol="USDJPY", base_asset="USD", quote_ccy="JPY"),
    "XAUUSD": Instrument(venue="mt5", venue_symbol="XAUUSD", base_asset="XAU", quote_ccy="USD"),
}
RATES = {"USD": D(1), "JPY": D(1) / D(150)}


def to_base(ccy: str, x: D) -> D | None:
    r = RATES.get(ccy)
    return None if r is None else x * r


class Clock:
    def __init__(self) -> None:
        self.t = 1_800_000_000.0

    def __call__(self) -> float:
        return self.t


def mk(fake: FakeMt5 | None = None, *, live: bool = False, env: dict[str, str] | None = None,
       **cfg: Any) -> tuple[Mt5Broker, FakeMt5, list[tuple[str, dict[str, Any]]], Clock]:
    fake = fake or FakeMt5()
    creds = credentials(env or ENV, live=live)
    session = Mt5Session(creds, module=fake)
    events: list[tuple[str, dict[str, Any]]] = []
    clock = Clock()
    b = Mt5Broker(Mt5Config(**cfg), INST, to_base, session, clock=clock,
                  emit=lambda ev, **k: events.append((ev, k)),
                  asset_classes={"EURUSD": AssetClass.FX, "USDJPY": AssetClass.FX,
                                 "XAUUSD": AssetClass.COMMODITY})
    return b, fake, events, clock


def order(sym: str = "EURUSD", side: Side = Side.BUY, qty: str = "1500", cid: str = "s1-run-1",
          otype: OrderType = OrderType.MARKET, limit: str | None = None) -> Order:
    ac = AssetClass.COMMODITY if sym == "XAUUSD" else AssetClass.FX
    return Order(cid, sym, ac, side, D(qty), otype, D(limit) if limit else None, "s1", 0.0, 0.0)


# ---- credentials / session -----------------------------------------------------------------
def test_credentials_from_env_only_and_never_printed():
    c = credentials(ENV, live=False)
    assert c.login == LOGIN and c.server == SERVER and not c.live
    assert PASSWORD not in repr(c) and str(LOGIN) not in repr(c)
    with pytest.raises(RuntimeError, match="MT5_LOGIN, MT5_PASSWORD and MT5_SERVER"):
        credentials(ENV, live=True)  # live uses other names: a demo login never goes live
    with pytest.raises(RuntimeError, match="numeric"):
        credentials({**ENV, "MT5_DEMO_LOGIN": "abc"}, live=False)


async def test_session_runs_on_one_worker_thread_and_logs_in():
    b, fake, _, _ = mk()
    await b.start()
    assert fake.init_kw["login"] == LOGIN and fake.init_kw["server"] == SERVER
    assert fake.threads == {next(iter(fake.threads))} and next(iter(fake.threads)).startswith("fluyt-mt5")
    await b.close()


async def test_paper_refuses_real_account():
    fake = FakeMt5()
    fake.account.trade_mode = 2
    b, *_ = mk(fake)
    with pytest.raises(RuntimeError, match="DEMO account"):
        await b.start()
    s = b._s
    with pytest.raises(Mt5AccountError):  # fatal: never retried into a real account
        await s.run(lambda m: None, 1)


async def test_live_refuses_demo_account_and_wrong_login():
    env = {"MT5_LOGIN": str(LOGIN), "MT5_PASSWORD": "x", "MT5_SERVER": SERVER}
    b, *_ = mk(live=True, env=env)
    with pytest.raises(RuntimeError, match="not a real account"):
        await b.start()
    fake = FakeMt5()
    fake.account.login = 999
    b2, *_ = mk(fake)
    with pytest.raises(RuntimeError, match="another account"):
        await b2.start()


async def test_terminal_down_is_transient_then_recovers():
    fake = FakeMt5()
    fake.init_ok = False
    b, *_ = mk(fake, startup_retries=0)
    with pytest.raises(TransientBrokerError, match="initialize failed"):
        await b.start()
    fake.init_ok = True
    await b.start()


@pytest.mark.parametrize("attr,val,msg", [
    ("margin_mode", 2, "HEDGING"), ("currency", "USC", "cent accounts"), ("trade_expert", False, "automated"),
])
async def test_start_refuses_unsafe_accounts(attr, val, msg):
    fake = FakeMt5()
    setattr(fake.account, attr, val)
    b, *_ = mk(fake)
    with pytest.raises(RuntimeError, match=msg):
        await b.start()


async def test_start_refuses_algo_trading_off_and_wrong_quote_ccy():
    fake = FakeMt5()
    fake.terminal.trade_allowed = False
    b, *_ = mk(fake)
    with pytest.raises(RuntimeError, match="Algo Trading"):
        await b.start()
    fake2 = FakeMt5()
    fake2.symbols["USDJPY"].currency_profit = "USD"
    b2, *_ = mk(fake2)
    with pytest.raises(RuntimeError, match="USDJPY is quoted in USD"):
        await b2.start()


# ---- submit -----------------------------------------------------------------------------------
async def test_market_buy_rounds_down_to_lots_and_fills():
    b, fake, _, _ = mk()
    await b.start()
    f = await b.submit_order(order(qty="1500"))  # 0.015 lot -> 0.01 lot (never more than approved)
    req = fake.requests[-1]
    assert req["volume"] == 0.01 and req["type"] == 0 and req["action"] == 1
    assert req["type_filling"] == 0 and req["comment"] == "s1-run-1" and req["magic"] == 861_001
    assert req["price"] == 1.1001 and req["deviation"] == 20
    assert f.qty == D(1000) and f.price == D("1.1001") and f.quote_price == D("1.1001")
    assert f.fee == D("0.7") and f.side is Side.BUY


async def test_ioc_symbol_and_contract_size():
    b, fake, _, _ = mk()
    await b.start()
    f = await b.submit_order(order("XAUUSD", Side.SELL, qty="2"))  # 100 oz/lot -> 0.02 lot
    assert fake.requests[-1]["type_filling"] == 1 and fake.requests[-1]["volume"] == 0.02
    assert f.qty == D(2) and f.price == D("2000.0") and f.side is Side.SELL


async def test_jpy_fill_converted_to_base_with_quote_price():
    b, _, _, _ = mk()
    await b.start()
    f = await b.submit_order(order("USDJPY", qty="1000"))
    assert f.quote_price == D("150.02") and f.price == D("150.02") / D(150)


async def test_below_minimum_never_sent():
    b, fake, _, _ = mk()
    await b.start()
    with pytest.raises(BrokerError, match="below the MT5 minimum"):
        await b.submit_order(order(qty="999"))
    assert fake.requests == []


async def test_limit_through_market_refused_and_marketable_limit_uses_distance():
    b, fake, events, _ = mk()
    await b.start()
    with pytest.raises(BrokerError, match="through the limit"):
        await b.submit_order(order(otype=OrderType.LIMIT, limit="1.1000", cid="l1"))
    assert fake.requests == []
    await b.submit_order(order(otype=OrderType.LIMIT, limit="1.1006", cid="l2"))
    assert fake.requests[-1]["deviation"] == 50  # (1.1006 - 1.1001) / 0.00001
    fake.fill_price = 1.1010  # market execution ignored the allowance
    await b.submit_order(order(otype=OrderType.LIMIT, limit="1.1006", cid="l3"))
    assert any(e == "mt5_limit_breached" for e, _ in events)


async def test_requote_is_transient_and_same_id_may_retry():
    b, fake, _, _ = mk()
    await b.start()
    fake.send_hook = lambda req: fake.result(10004, "Requote")
    with pytest.raises(TransientBrokerError, match="REQUOTE"):
        await b.submit_order(order())
    fake.send_hook = None
    assert (await b.submit_order(order())).qty == D(1000)
    with pytest.raises(BrokerError, match="already sent"):
        await b.submit_order(order())


async def test_no_money_is_definitive_reject():
    b, fake, _, _ = mk()
    await b.start()
    fake.send_hook = lambda req: fake.result(10019, "No money")
    with pytest.raises(BrokerError, match="NO_MONEY") as ei:
        await b.submit_order(order())
    assert not isinstance(ei.value, TransientBrokerError)


@pytest.mark.parametrize("code,exc", [(-10004, TransientBrokerError), (-10005, Mt5UnknownStatus),
                                      (-2, BrokerError)])
async def test_order_send_none_by_ipc_error(code, exc):
    b, fake, _, _ = mk()
    await b.start()
    fake.send_hook = lambda req: None
    fake.err = (code, "x")
    with pytest.raises(exc):
        await b.submit_order(order())


async def test_placed_is_unknown_then_reconciled_from_history():
    b, fake, _, _ = mk()
    await b.start()
    fake.send_hook = lambda req: (fake.execute(req), fake.result(10008, "placed"))[1]
    with pytest.raises(Mt5UnknownStatus):
        await b.submit_order(order())
    f = await b.get_order("s1-run-1")
    assert f is not None and f.qty == D(1000) and f.fee == D("0.7")


async def test_timeout_is_unknown_and_late_execution_is_found():
    b, fake, _, _ = mk(call_timeout_s=0.05)
    await b.start()
    fake.send_delay = 0.2
    with pytest.raises(Mt5UnknownStatus):
        await b.submit_order(order())
    await asyncio.sleep(0.3)  # the request went out after all
    fake.send_delay = 0
    f = await b.get_order("s1-run-1")
    assert f is not None and f.qty == D(1000)


async def test_queued_call_past_deadline_never_runs():
    b, fake, _, _ = mk(call_timeout_s=0.05)
    await b.start()
    fake.send_delay = 0.3
    first = asyncio.ensure_future(b.submit_order(order(cid="a")))
    await asyncio.sleep(0.01)
    with pytest.raises(TransientBrokerError, match="not sent"):  # queued behind "a", expired
        await b.submit_order(order(cid="b"))
    with pytest.raises(Mt5UnknownStatus):
        await first
    await asyncio.sleep(0.4)
    assert [r["comment"] for r in fake.requests] == ["a"]


# ---- get_order / reconcile -----------------------------------------------------------------
async def test_get_order_not_found_after_grace():
    b, fake, _, clock = mk(not_found_grace_s=5, reconcile_max_wait_s=0)
    await b.start()
    fake.send_hook = lambda req: fake.result(10012, "timeout")  # unknown, but nothing executed
    with pytest.raises(Mt5UnknownStatus):
        await b.submit_order(order())
    with pytest.raises(TransientBrokerError, match="grace"):
        await b.get_order("s1-run-1")
    clock.t += 6
    with pytest.raises(BrokerOrderNotFound):
        await b.get_order("s1-run-1")


async def test_get_order_cancelled_and_working():
    from types import SimpleNamespace as NS
    b, fake, _, _ = mk()
    await b.start()
    fake.hist_orders.append(NS(ticket=1, state=2, magic=861_001, comment="c1"))
    with pytest.raises(Mt5OrderClosedUnfilled):
        await b.get_order("c1")
    fake.orders.append(NS(ticket=2, magic=861_001, comment="c2"))
    with pytest.raises(TransientBrokerError, match="working"):
        await b.get_order("c2")
    fake.hist_orders.append(NS(ticket=3, state=2, magic=1, comment="c3"))  # other EA's order
    with pytest.raises(BrokerOrderNotFound):
        await b.get_order("c3")


async def test_restart_finds_fill_by_comment_with_hashed_long_id():
    cid = "trend_ensemble-0123456789ab-1234"  # 32 chars > MT5's 31
    b, fake, _, _ = mk()
    await b.start()
    await b.submit_order(order("XAUUSD", qty="1", cid=cid))
    assert fake.requests[-1]["comment"] == comment_tag(cid) and len(comment_tag(cid)) == 31
    b2, *_ = mk(fake)  # new process: no memory of the send
    await b2.start()
    f = await b2.get_order(cid)
    assert f is not None and f.symbol == "XAUUSD" and f.qty == D(1) and f.side is Side.BUY


# ---- positions / cancel_all ------------------------------------------------------------------
async def test_positions_signed_for_every_mapped_symbol():
    b, fake, _, _ = mk()
    await b.start()
    await b.submit_order(order("EURUSD", Side.SELL, qty="20000", cid="x1"))
    await b.submit_order(order("XAUUSD", qty="3", cid="x2"))
    fake.net["GBPUSD"] = 1.0  # not mapped: ignored
    assert await b.get_positions() == {"EURUSD": D(-20000), "USDJPY": D(0), "XAUUSD": D(3)}


async def test_cancel_all_only_touches_own_magic():
    from types import SimpleNamespace as NS
    b, fake, _, _ = mk()
    await b.start()
    fake.orders = [NS(ticket=1, magic=861_001, comment="a"), NS(ticket=2, magic=7, comment="manual")]
    await b.cancel_all()
    assert [o.ticket for o in fake.orders] == [2]


# ---- account (risk.leverage) ------------------------------------------------------------------
async def test_get_account_reads_equity_margin_and_stop_out():
    b, fake, _, clock = mk()
    await b.start()
    fake.account.__dict__.update(equity=10_150.5, margin=150.0, margin_level=6767.0,
                                 margin_so_mode=0, margin_so_so=50.0)
    a = await b.get_account()
    assert a.equity == D("10150.5") and a.margin_used == D("150.0")
    assert a.margin_level_pct == D("6767.0") and a.stop_out_level_pct == D("50.0")
    assert a.ts == clock.t


async def test_get_account_flat_and_money_stop_out_mode():
    b, fake, _, _ = mk()
    await b.start()
    fake.account.__dict__.update(equity=10_000.0, margin=0.0, margin_level=0.0,
                                 margin_so_mode=1, margin_so_so=100.0)
    a = await b.get_account()
    assert a.margin_level_pct is None and a.stop_out_level_pct is None


async def test_get_account_unavailable_is_transient():
    from fluyt.execution.broker import TransientBrokerError
    b, fake, _, _ = mk()
    await b.start()
    fake.account_info = lambda: None  # type: ignore[method-assign]
    with pytest.raises(TransientBrokerError):
        await b.get_account()
