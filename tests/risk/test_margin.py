"""Risk gate: shorts, reduce_only orders and margin checks for leveraged symbols (perps)."""
from __future__ import annotations

from decimal import Decimal as D

import pytest
from pydantic import ValidationError

from fluyt.execution.journal import order_from_json, order_to_json
from fluyt.models import AssetClass, Order, OrderType, Side
from fluyt.risk import RiskGate
from fluyt.risk.gate import Code
from tests.risk.test_gate import NOW, cfg, fill_for, order

MARGIN = {"max_account_leverage": D("1.5"), "max_symbol_leverage": 2,
          "min_liquidation_distance_pct": D(25), "max_margin_age_s": 120}
SYMS = {
    "BTC": {"asset_class": "crypto", "max_position_notional": D(3_000)},  # spot: no shorts
    "BTCP": {"asset_class": "crypto", "leverage": 2, "max_position_notional": D(9_000)},  # perp
    "ETHP": {"asset_class": "crypto", "leverage": 2, "max_position_notional": D(9_000)},
    "EURUSD": {"asset_class": "fx"},
}


def mcfg(**kw):
    return cfg(symbols={**SYMS, **kw.pop("symbols", {})}, margin={**MARGIN, **kw.pop("margin", {})}, **kw)


def po(sym: str, side: Side, qty: str, reduce_only: bool = False, ts: float = NOW) -> Order:
    ac = AssetClass.FX if sym == "EURUSD" else AssetClass.CRYPTO
    o = order(sym, side, qty, ac=ac, tick_ts=ts)
    return Order(o.client_order_id, o.symbol, o.asset_class, o.side, o.qty, OrderType.MARKET, None,
                 o.strategy_id, o.tick_ts, o.created_ts, reduce_only)


def fill(g: RiskGate, o: Order, px: str) -> None:
    d = g.check(o, D(px), NOW)
    assert d, d.reason
    g.on_fill(fill_for(o, px))


@pytest.fixture
def g() -> RiskGate:
    gate = RiskGate(mcfg())
    gate.update_margin(D(10_000), {}, NOW)
    return gate


# ---- shorts ---------------------------------------------------------------------------------
def test_spot_crypto_short_rejected(g):
    d = g.check(po("BTC", Side.SELL, "0.01"), D(100), NOW)
    assert not d and d.code == Code.SHORT_NOT_ALLOWED


def test_fx_short_allowed_by_default(g):
    assert g.check(po("EURUSD", Side.SELL, "1000"), D("1.1"), NOW)


def test_perp_short_allowed_and_tracked(g):
    fill(g, po("BTCP", Side.SELL, "0.05"), "100000")
    assert g.positions["BTCP"].qty == D("-0.05")
    g.update_price("BTCP", D(90_000), NOW)
    assert g.unrealized() == D(500)  # short gains when price falls


def test_allow_short_false_overrides_leverage():
    gate = RiskGate(mcfg(symbols={"BTCP": {"asset_class": "crypto", "leverage": 2, "allow_short": False}}))
    gate.update_margin(D(10_000), {}, NOW)
    assert gate.check(po("BTCP", Side.SELL, "0.01"), D(100), NOW).code == Code.SHORT_NOT_ALLOWED


def test_flip_long_to_short_needs_short_permission(g):
    fill(g, po("BTC", Side.BUY, "0.01"), "100")
    d = g.check(po("BTC", Side.SELL, "0.02"), D(100), NOW)
    assert d.code == Code.SHORT_NOT_ALLOWED
    assert g.check(po("BTC", Side.SELL, "0.01"), D(100), NOW)  # plain exit is fine


# ---- reduce_only flag -----------------------------------------------------------------------
def test_reduce_only_order_must_reduce(g):
    d = g.check(po("BTCP", Side.SELL, "0.01", reduce_only=True), D(100_000), NOW)
    assert not d and d.code == Code.NOT_REDUCING
    fill(g, po("BTCP", Side.BUY, "0.02"), "100000")
    assert g.check(po("BTCP", Side.SELL, "0.01", reduce_only=True), D(100_000), NOW)
    assert g.check(po("BTCP", Side.SELL, "0.05", reduce_only=True), D(100_000), NOW).code == Code.NOT_REDUCING


def test_flatten_orders_are_reduce_only(g):
    fill(g, po("BTCP", Side.SELL, "0.02"), "100000")
    (f,) = g.flatten_orders(NOW)
    assert f.reduce_only and f.side is Side.BUY and f.qty == D("0.02")


def test_journal_keeps_reduce_only():
    o = po("BTCP", Side.SELL, "0.01", reduce_only=True)
    assert order_from_json(order_to_json(o)) == o
    plain = po("BTCP", Side.SELL, "0.01")
    assert "ro" not in order_to_json(plain) and order_from_json(order_to_json(plain)) == plain


# ---- margin ---------------------------------------------------------------------------------
def test_no_margin_snapshot_blocks_entries_not_exits():
    gate = RiskGate(mcfg())
    d = gate.check(po("BTCP", Side.BUY, "0.01"), D(100_000), NOW)
    assert d.code == Code.MARGIN_DATA
    gate.update_margin(D(10_000), {}, NOW)
    fill(gate, po("BTCP", Side.BUY, "0.01"), "100000")
    gate._margin = None  # e.g. after a restart, before the first snapshot
    assert gate.check(po("BTCP", Side.SELL, "0.01"), D(100_000), NOW)


def test_unleveraged_symbols_ignore_margin_data():
    gate = RiskGate(mcfg())
    assert gate.check(po("EURUSD", Side.BUY, "1000"), D("1.1"), NOW)


def test_stale_margin_snapshot_rejected(g):
    g.update_margin(D(10_000), {}, NOW - 121)
    assert g.check(po("BTCP", Side.BUY, "0.01"), D(100_000), NOW).code == Code.MARGIN_DATA


def test_non_positive_equity_rejected(g):
    g.update_margin(D(0), {}, NOW)
    assert g.check(po("BTCP", Side.BUY, "0.01"), D(100_000), NOW).code == Code.MARGIN_DATA


def test_account_leverage_cap_counts_all_perps_and_shorts(g):
    fill(g, po("BTCP", Side.SELL, "0.08"), "100000")  # 8,000 short
    assert g.account_leverage() == D("0.8")
    # +7,000 long ETH -> 15,000 gross / 10,000 = 1.5x: exactly at the limit is allowed
    assert g.check(po("ETHP", Side.BUY, "2"), D(3_500), NOW)
    d = g.check(po("ETHP", Side.BUY, "0.1"), D(3_500), NOW)  # pending 7,000 counts too
    assert d.code == Code.LEVERAGE and "1.54x" in d.reason


def test_leverage_ignores_unleveraged_positions(g):
    fill(g, po("EURUSD", Side.BUY, "7000"), "1.1")
    assert g.check(po("BTCP", Side.BUY, "0.075"), D(100_000), NOW)  # 7,500 perp, 7,700 FX ignored


def test_near_liquidation_blocks_adding_but_not_exits(g):
    fill(g, po("BTCP", Side.BUY, "0.02"), "100000")
    g.update_margin(D(10_000), {"BTCP": D(80_000)}, NOW)
    g.update_price("BTCP", D(100_000), NOW)
    assert g.liquidation_distance_pct("BTCP") == D(20)
    d = g.check(po("BTCP", Side.BUY, "0.001"), D(100_000), NOW)
    assert d.code == Code.LIQUIDATION
    assert g.check(po("BTCP", Side.SELL, "0.01"), D(100_000), NOW)


def test_liquidation_distance_short_and_beyond(g):
    fill(g, po("BTCP", Side.SELL, "0.02"), "100000")
    g.update_margin(D(10_000), {"BTCP": D(150_000)}, NOW)
    g.update_price("BTCP", D(100_000), NOW)
    assert g.liquidation_distance_pct("BTCP") == D(50)
    g.update_price("BTCP", D(160_000), NOW)
    assert g.liquidation_distance_pct("BTCP") == D(0)


def test_far_from_liquidation_allows_adding(g):
    fill(g, po("BTCP", Side.BUY, "0.02"), "100000")
    g.update_margin(D(10_000), {"BTCP": D(50_500)}, NOW)
    assert g.check(po("BTCP", Side.BUY, "0.01"), D(100_000), NOW)


# ---- config ---------------------------------------------------------------------------------
def test_leverage_needs_margin_section():
    with pytest.raises(ValidationError, match="risk.margin"):
        cfg(symbols={"BTCP": {"asset_class": "crypto", "leverage": 2}})


def test_leverage_above_symbol_cap_refused():
    with pytest.raises(ValidationError, match="max_symbol_leverage"):
        mcfg(symbols={"BTCP": {"asset_class": "crypto", "leverage": 3}})


def test_leverage_too_close_to_liquidation_refused():
    with pytest.raises(ValidationError, match="liquidates after"):
        mcfg(margin={"min_liquidation_distance_pct": D(50)})


def test_short_allowed_defaults():
    c = mcfg()
    assert not c.short_allowed("BTC") and c.short_allowed("BTCP") and c.short_allowed("EURUSD")
