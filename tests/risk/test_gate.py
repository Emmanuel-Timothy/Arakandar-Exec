from __future__ import annotations

import itertools
from decimal import Decimal as D
from pathlib import Path

import pytest

from fluyt.config import RiskConfig
from fluyt.models import AssetClass, Fill, Order, OrderType, Position, Side
from fluyt.risk import KillSwitch, RiskGate
from fluyt.risk.gate import Code

NOW = 1_000_000.0
_ids = itertools.count()


def cfg(**kw) -> RiskConfig:
    base = dict(
        max_position_notional_per_asset={c: D(10_000) for c in AssetClass},
        max_position_notional_per_class={c: D(25_000) for c in AssetClass},
        max_total_exposure=D(40_000),
        max_order_notional=D(8_000),
        max_daily_loss=D(500),
        max_tick_age_s=5.0,
        max_tick_age_s_by_class={AssetClass.CRYPTO: 1.0},
        duplicate_window_s=2.0,
        max_orders_per_minute=1000,
        symbols={
            "AAPL": {"asset_class": "stock"},
            "MSFT": {"asset_class": "stock"},
            "TSLA": {"asset_class": "stock"},
            "BTC": {"asset_class": "crypto", "max_position_notional": D(3_000)},
            "EURUSD": {"asset_class": "fx"},
            "XAU": {"asset_class": "commodity"},
        },
    )
    base.update(kw)
    return RiskConfig.model_validate(base)


def order(sym="AAPL", side=Side.BUY, qty="10", ac=None, otype=OrderType.MARKET, limit=None, tick_ts=NOW, oid=None):
    ac = ac or {"BTC": AssetClass.CRYPTO, "EURUSD": AssetClass.FX, "XAU": AssetClass.COMMODITY}.get(sym, AssetClass.STOCK)
    return Order(
        client_order_id=oid or f"o{next(_ids)}",
        symbol=sym,
        asset_class=ac,
        side=side,
        qty=D(qty),
        order_type=otype,
        limit_price=D(limit) if limit is not None else None,
        strategy_id="t",
        tick_ts=tick_ts,
        created_ts=tick_ts,
    )


def fill_for(o: Order, price: str, qty: str | None = None, fee: str = "0") -> Fill:
    return Fill(o.client_order_id, o.symbol, o.asset_class, o.side, D(qty) if qty else o.qty, D(price), D(fee), NOW)


@pytest.fixture
def gate() -> RiskGate:
    return RiskGate(cfg())


def buy_and_fill(g: RiskGate, sym: str, qty: str, px: str, now: float = NOW) -> Order:
    o = order(sym, Side.BUY, qty, tick_ts=now)
    assert g.check(o, D(px), now), "setup order rejected"
    g.on_fill(fill_for(o, px))
    return o


# ---------- happy path ----------

def test_approves_valid_order(gate):
    d = gate.check(order(), D("100"), NOW)
    assert d.approved and bool(d) and d.code == ""


# ---------- kill switch ----------

def test_kill_switch_blocks_everything(gate):
    buy_and_fill(gate, "AAPL", "10", "100")
    gate.kill_switch.trip("manual")
    assert gate.halted
    for o in (order(), order(side=Side.SELL, qty="10")):
        d = gate.check(o, D("100"), NOW + 3)
        assert not d and d.code == Code.KILL_SWITCH


def test_kill_switch_allows_reducing_when_configured():
    g = RiskGate(cfg(kill_switch_allows_reducing=True))
    buy_and_fill(g, "AAPL", "10", "100")
    g.kill_switch.trip("x")
    assert not g.check(order(qty="1"), D("100"), NOW)
    assert g.check(order(side=Side.SELL, qty="10"), D("100"), NOW)


def test_kill_switch_sentinel_file(tmp_path: Path):
    f = tmp_path / "KILL"
    g = RiskGate(cfg(kill_switch_file=f))
    assert g.check(order(), D("100"), NOW)
    f.touch()
    assert g.check(order(qty="2"), D("100"), NOW).code == Code.KILL_SWITCH
    with pytest.raises(RuntimeError):
        g.kill_switch.reset()
    f.unlink()
    assert g.kill_switch.is_tripped  # stays tripped until manual reset
    g.kill_switch.reset()
    assert g.check(order(qty="3"), D("100"), NOW)


def test_shared_kill_switch_object():
    ks = KillSwitch()
    g = RiskGate(cfg(), ks)
    ks.trip("executor")
    assert g.check(order(), D("100"), NOW).code == Code.KILL_SWITCH


# ---------- validation ----------

@pytest.mark.parametrize(
    "kw,mark,code",
    [
        (dict(sym="NOPE"), "100", Code.UNKNOWN_SYMBOL),
        (dict(ac=AssetClass.FX), "100", Code.INVALID),
        (dict(qty="0"), "100", Code.INVALID),
        (dict(qty="-1"), "100", Code.INVALID),
        (dict(qty="NaN"), "100", Code.INVALID),
        (dict(qty="Infinity"), "100", Code.INVALID),
        (dict(), "0", Code.INVALID),
        (dict(), "NaN", Code.INVALID),
        (dict(otype=OrderType.LIMIT), "100", Code.INVALID),
        (dict(otype=OrderType.MARKET, limit="100"), "100", Code.INVALID),
    ],
)
def test_invalid_orders_rejected(gate, kw, mark, code):
    assert gate.check(order(**kw), D(mark), NOW).code == code


def test_non_decimal_inputs_rejected(gate):
    assert gate.check(order(), 100.0, NOW).code == Code.INVALID  # type: ignore[arg-type]


# ---------- stale data ----------

def test_stale_tick_rejected(gate):
    assert gate.check(order(tick_ts=NOW - 5.01), D("100"), NOW).code == Code.STALE_DATA
    assert gate.check(order(tick_ts=NOW - 4.9), D("100"), NOW)


def test_per_class_staleness(gate):
    assert gate.check(order("BTC", qty="0.01", tick_ts=NOW - 1.5), D("50000"), NOW).code == Code.STALE_DATA


def test_future_tick_rejected(gate):
    assert gate.check(order(tick_ts=NOW + 10), D("100"), NOW).code == Code.STALE_DATA


# ---------- duplicates / conflicts ----------

def test_duplicate_client_order_id(gate):
    o = order(oid="same")
    assert gate.check(o, D("100"), NOW)
    gate.on_reject_or_cancel(o)
    assert gate.check(order(oid="same", qty="5", tick_ts=NOW + 10), D("100"), NOW + 10).code == Code.DUPLICATE


def test_identical_order_within_window(gate):
    assert gate.check(order(qty="7"), D("100"), NOW)
    assert gate.check(order(qty="7", tick_ts=NOW + 1), D("100"), NOW + 1).code == Code.DUPLICATE
    assert gate.check(order(qty="7", tick_ts=NOW + 3), D("100"), NOW + 3)


def test_conflicting_pending_order(gate):
    buy_and_fill(gate, "AAPL", "10", "100")
    assert gate.check(order(qty="5"), D("100"), NOW)  # pending buy
    assert gate.check(order(side=Side.SELL, qty="5"), D("100"), NOW).code == Code.CONFLICT


def test_rejected_order_does_not_reserve(gate):
    gate.check(order(tick_ts=NOW - 100), D("100"), NOW)
    assert gate.check(order(side=Side.SELL, qty="1"), D("100"), NOW)  # no phantom conflict


# ---------- rate limit / price sanity ----------

def test_rate_limit():
    g = RiskGate(cfg(max_orders_per_minute=3, duplicate_window_s=0))
    for i in range(3):
        assert g.check(order(qty="1"), D("1"), NOW + i)
    assert g.check(order(qty="1"), D("1"), NOW + 3).code == Code.RATE_LIMIT
    assert g.check(order(qty="1", tick_ts=NOW + 61), D("1"), NOW + 61)


def test_limit_price_deviation(gate):
    assert gate.check(order(otype=OrderType.LIMIT, limit="110"), D("100"), NOW).code == Code.PRICE_DEVIATION
    assert gate.check(order(otype=OrderType.LIMIT, limit="104"), D("100"), NOW)


# ---------- size and exposure ----------

def test_max_order_notional(gate):
    assert gate.check(order(qty="81"), D("100"), NOW).code == Code.ORDER_SIZE


def test_limit_order_valued_at_worse_price(gate):
    # 79 * 100 = 7900 ok on mark, but limit 104 -> 8216 > 8000
    assert gate.check(order(qty="79", otype=OrderType.LIMIT, limit="104"), D("100"), NOW).code == Code.ORDER_SIZE


def test_per_asset_limit_includes_position_and_pending(gate):
    buy_and_fill(gate, "AAPL", "60", "100")  # 6000
    assert gate.check(order(qty="30"), D("100"), NOW)  # pending -> 9000
    assert gate.check(order(qty="11"), D("100"), NOW).code == Code.ASSET_LIMIT


def test_symbol_override_limit(gate):
    assert gate.check(order("BTC", qty="0.07"), D("50000"), NOW).code == Code.ASSET_LIMIT
    assert gate.check(order("BTC", qty="0.05"), D("50000"), NOW)


def test_per_class_limit(gate):
    buy_and_fill(gate, "AAPL", "80", "100")
    buy_and_fill(gate, "MSFT", "80", "100", NOW + 3)
    buy_and_fill(gate, "MSFT", "10", "100", NOW + 6)  # stock = 17000
    buy_and_fill(gate, "TSLA", "70", "100", NOW + 9)  # 24000
    assert gate.check(order("TSLA", qty="11", tick_ts=NOW + 9), D("100"), NOW + 9).code == Code.CLASS_LIMIT


def test_total_exposure():
    g = RiskGate(cfg(max_total_exposure=D(15_000)))
    buy_and_fill(g, "AAPL", "80", "100")
    buy_and_fill(g, "XAU", "3", "2000")  # 14000
    assert g.check(order("EURUSD", qty="1001"), D("1"), NOW).code == Code.EXPOSURE_LIMIT
    assert g.check(order("EURUSD", qty="1000"), D("1"), NOW)


def test_short_positions_count_as_exposure(gate):
    o = order(side=Side.SELL, qty="80")
    assert gate.check(o, D("100"), NOW)
    gate.on_fill(fill_for(o, "100"))
    assert gate.positions["AAPL"].qty == D(-80)
    assert gate.check(order(side=Side.SELL, qty="21", tick_ts=NOW + 3), D("100"), NOW + 3).code == Code.ASSET_LIMIT


def test_flip_through_zero_is_not_reducing(gate):
    buy_and_fill(gate, "AAPL", "50", "100")
    # sell 150 => short 100 = 10000 ok asset, but order notional 15000 > 8000
    assert gate.check(order(side=Side.SELL, qty="150"), D("100"), NOW).code == Code.ORDER_SIZE


def test_reducing_orders_skip_size_limits():
    g = RiskGate(cfg())
    buy_and_fill(g, "AAPL", "80", "100")
    # price spikes: position now 16000 > 10000 asset limit; reducing sell still allowed
    assert g.check(order(side=Side.SELL, qty="80", tick_ts=NOW + 3), D("200"), NOW + 3)


# ---------- reservations ----------

def test_cancel_releases_reservation(gate):
    o = order(qty="80")
    assert gate.check(o, D("100"), NOW)
    assert gate.check(order(qty="30"), D("100"), NOW).code == Code.ASSET_LIMIT
    gate.on_reject_or_cancel(o)
    assert gate.check(order(qty="30"), D("100"), NOW)


def test_ioc_partial_fill_releases_whole_reservation(gate):
    o = order(qty="80")
    gate.check(o, D("100"), NOW)
    gate.on_fill(fill_for(o, "100", qty="10"))
    assert gate.positions["AAPL"].qty == D(10)
    assert gate.check(order(qty="80", tick_ts=NOW + 3), D("100"), NOW + 3)  # 9000


def test_resting_partial_fill_keeps_remaining_reserved(gate):
    o = order(qty="80")
    gate.check(o, D("100"), NOW)
    gate.on_fill(fill_for(o, "100", qty="10"), order_done=False)
    assert gate.check(order(qty="25", tick_ts=NOW + 3), D("100"), NOW + 3).code == Code.ASSET_LIMIT


# ---------- PnL / daily loss ----------

def test_realized_pnl_and_fees(gate):
    buy_and_fill(gate, "AAPL", "10", "100")
    s = order(side=Side.SELL, qty="10", tick_ts=NOW + 3)
    assert gate.check(s, D("110"), NOW + 3)
    gate.on_fill(fill_for(s, "110", fee="1"))
    assert gate.realized_today == D(99)
    assert "AAPL" in gate.positions and gate.positions["AAPL"].qty == 0


def test_daily_loss_halts_new_risk_but_allows_reducing(gate):
    buy_and_fill(gate, "AAPL", "50", "100")
    gate.update_price("AAPL", D("89.99"), NOW + 1)  # -500.5
    assert gate.halted and gate.daily_loss_hit
    assert gate.check(order(qty="1", tick_ts=NOW + 1), D("89.99"), NOW + 1).code == Code.DAILY_LOSS
    assert gate.check(order("MSFT", qty="1", tick_ts=NOW + 1), D("10"), NOW + 1).code == Code.DAILY_LOSS
    assert gate.check(order(side=Side.SELL, qty="50", tick_ts=NOW + 1), D("89.99"), NOW + 1)


def test_daily_loss_is_sticky_until_reset_day(gate):
    buy_and_fill(gate, "AAPL", "50", "100")
    gate.update_price("AAPL", D("89"), NOW + 1)
    gate.update_price("AAPL", D("120"), NOW + 2)  # recovery does not un-halt
    assert gate.daily_loss_hit
    gate.reset_day(NOW + 3)
    assert not gate.halted
    assert gate.daily_pnl() == 0  # unrealized carried in as start-of-day baseline


def test_daily_loss_from_check_mark(gate):
    buy_and_fill(gate, "AAPL", "50", "100")
    assert gate.check(order(qty="1", tick_ts=NOW + 1), D("89"), NOW + 1).code == Code.DAILY_LOSS


def test_old_price_update_ignored(gate):
    buy_and_fill(gate, "AAPL", "50", "100")
    gate.update_price("AAPL", D("101"), NOW + 5)
    gate.update_price("AAPL", D("50"), NOW + 1)  # out of order
    assert not gate.daily_loss_hit


def test_flatten_orders_pass_gate_when_daily_halted(gate):
    buy_and_fill(gate, "AAPL", "50", "100")
    s = order(side=Side.SELL, qty="2")
    gate.check(s, D("100"), NOW)
    gate.on_fill(fill_for(s, "100"))  # AAPL long 48
    o = order("XAU", side=Side.SELL, qty="2", tick_ts=NOW + 3)
    assert gate.check(o, D("2000"), NOW + 3)
    gate.on_fill(fill_for(o, "2000"))  # XAU short 2
    gate.update_price("AAPL", D("80"), NOW + 4)
    assert gate.daily_loss_hit
    fl = gate.flatten_orders(NOW + 4)
    assert {(f.symbol, f.side, f.qty) for f in fl} == {("AAPL", Side.SELL, D(48)), ("XAU", Side.BUY, D(2))}
    xau = next(f for f in fl if f.symbol == "XAU")
    assert gate.check(next(f for f in fl if f.symbol == "AAPL"), D("80"), NOW + 4)
    assert gate.check(xau, D("2000"), NOW + 4.5)  # XAU tick at NOW+3, still fresh


def test_sync_positions_replaces_state(gate):
    buy_and_fill(gate, "AAPL", "10", "100")
    gate.sync_positions([Position("MSFT", AssetClass.STOCK, D(95), D(100))])
    assert set(gate.positions) == {"MSFT"}
    assert gate.check(order("MSFT", qty="10", tick_ts=NOW), D("100"), NOW).code == Code.ASSET_LIMIT


def test_internal_error_fails_closed(gate, monkeypatch):
    monkeypatch.setattr(gate, "_projected", lambda s: 1 / 0)
    d = gate.check(order(), D("100"), NOW)
    assert not d and d.code == Code.INTERNAL


@pytest.mark.parametrize("qty,price,fee", [("0", "100", "0"), ("1", "0", "0"), ("1", "NaN", "0"), ("1", "100", "NaN")])
def test_malformed_fill_raises_without_state_change(gate, qty, price, fee):
    o = order()
    gate.check(o, D("100"), NOW)
    with pytest.raises(ValueError):
        gate.on_fill(Fill(o.client_order_id, "AAPL", AssetClass.STOCK, Side.BUY, D(qty), D(price), D(fee), NOW))
    assert "AAPL" not in gate.positions and gate.realized_today == 0
