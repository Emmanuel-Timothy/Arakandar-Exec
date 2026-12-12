"""Quote-currency P&L for pairs quoted in a floating foreign currency (USD/JPY, AUD/JPY)."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal as D

import pytest

from fluyt.execution.journal import fill_from_json, fill_to_json
from fluyt.models import AssetClass, Fill, Side
from fluyt.risk import RiskGate
from tests.risk.test_gate import NOW, cfg, order

SYMS = {"USDJPY": {"asset_class": "fx"}, "AUDJPY": {"asset_class": "fx"}, "EURUSD": {"asset_class": "fx"}}


def gate(limit: str = "500") -> RiskGate:
    return RiskGate(cfg(symbols=SYMS, max_daily_loss=D(limit)), quote_pnl_symbols={"USDJPY", "AUDJPY"})


def trade(g: RiskGate, sym: str, side: Side, qty: str, qp: str, rate: str, ts: float = NOW) -> Fill:
    """Fill at quote price qp (JPY) with quote->USD rate `rate`; mark first so check() passes."""
    usd = D(qp) * D(rate)
    g.update_price(sym, usd, ts, D(qp))
    o = order(sym, side, qty, ac=AssetClass.FX, tick_ts=ts)
    assert g.check(o, usd, ts), "rejected"
    f = Fill(o.client_order_id, sym, AssetClass.FX, side, D(qty), usd, D(0), ts, D(qp))
    g.on_fill(f)
    return f


def test_usdjpy_pnl_is_not_zero():
    g = gate()
    trade(g, "USDJPY", Side.BUY, "1000", "150", str(D(1) / D(150)))
    assert g.unrealized() == 0
    g.update_price("USDJPY", D(1), NOW + 1, D("151"))  # USD price of 1 USD is always ~1
    assert g.unrealized() == pytest.approx(D(1000) / D(151), abs=D("1e-9"))  # +1000 JPY in USD
    trade(g, "USDJPY", Side.SELL, "1000", "151", str(D(1) / D(151)), NOW + 2)
    assert g.realized_today == pytest.approx(D(1000) / D(151), abs=D("1e-9")) and g.unrealized() == 0
    assert g.positions["USDJPY"].qty == 0


def test_audjpy_pnl_in_yen_at_exit_rate():
    g = gate()
    trade(g, "AUDJPY", Side.BUY, "1000", "100", "0.0066")
    trade(g, "AUDJPY", Side.BUY, "1000", "102", "0.0066", NOW + 5)  # avg 101 JPY
    trade(g, "AUDJPY", Side.SELL, "500", "103", "0.0067", NOW + 10)
    assert g.realized_today == D(500) * D(2) * D("0.0067")
    g.update_price("AUDJPY", D("103") * D("0.0068"), NOW + 11, D("103"))
    assert g.unrealized() == D(1500) * D(2) * D("0.0068")


def test_short_flip_resets_quote_entry():
    g = gate()
    trade(g, "AUDJPY", Side.SELL, "1000", "100", "0.0066")
    trade(g, "AUDJPY", Side.BUY, "1500", "99", "0.0066", NOW + 1)  # +1000 JPY, now long 500 @ 99
    assert g.realized_today == D(1000) * D("0.0066")
    g.update_price("AUDJPY", D("100") * D("0.0066"), NOW + 2, D("100"))
    assert g.unrealized() == D(500) * D("0.0066")


def test_daily_loss_limit_sees_yen_losses():
    g = gate(limit="50")
    trade(g, "USDJPY", Side.BUY, "5000", "150", str(D(1) / D(150)))
    g.update_price("USDJPY", D(1), NOW + 1, D("148"))  # -10000 JPY ~ -67.6 USD
    assert g.daily_loss_hit


def test_fill_without_quote_price_rejected_state_untouched():
    g = gate()
    g.update_price("USDJPY", D(1), NOW, D("150"))
    o = order("USDJPY", Side.BUY, "100", ac=AssetClass.FX)
    assert g.check(o, D(1), NOW)
    with pytest.raises(ValueError, match="quote_price"):
        g.on_fill(Fill(o.client_order_id, "USDJPY", AssetClass.FX, Side.BUY, D(100), D(1), D(0), NOW))
    assert "USDJPY" not in g.positions


def test_usd_quoted_symbols_unchanged():
    g = gate()
    g.update_price("EURUSD", D("1.10"), NOW)
    o = order("EURUSD", Side.BUY, "1000", ac=AssetClass.FX)
    assert g.check(o, D("1.10"), NOW)
    g.on_fill(Fill(o.client_order_id, "EURUSD", AssetClass.FX, Side.BUY, D(1000), D("1.10"), D(0), NOW))
    g.update_price("EURUSD", D("1.11"), NOW + 1)
    assert g.unrealized() == D(10)


def test_restart_state_keeps_quote_entry_and_refuses_without_it():
    g = gate()
    trade(g, "AUDJPY", Side.BUY, "1000", "100", "0.0066")
    st = g.export_state()
    g2 = gate()
    g2.restore_state(st)
    trade(g2, "AUDJPY", Side.SELL, "1000", "101", "0.0066", NOW + 1)
    assert g2.realized_today == D(1000) * D("0.0066")
    for row in st["positions"]:  # type: ignore[union-attr]
        row.pop("qavg")
    with pytest.raises(ValueError, match="quote-currency entry"):
        gate().restore_state(st)


def test_journal_roundtrip_keeps_quote_price():
    f = Fill("c", "USDJPY", AssetClass.FX, Side.BUY, D(1), D("1.0"), D(0), NOW, D("150.123"))
    assert fill_from_json(fill_to_json(f)) == f
    old = fill_to_json(replace(f, quote_price=None))
    old.pop("qp")  # journal written before this field existed
    assert fill_from_json(old).quote_price is None
