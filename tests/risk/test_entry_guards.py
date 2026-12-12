"""Reduce-only, exit cooldown, loss-streak pause, per-order caps and per-strategy rate limits."""
from __future__ import annotations

import itertools
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path

import pytest

from fluyt.execution.journal import OrderJournal
from fluyt.execution.reconcile import restore_gate
from fluyt.models import AssetClass, Fill, Order, OrderType, Side
from fluyt.risk import KillSwitch, RiskGate
from fluyt.risk.gate import FLATTEN_STRATEGY, Code
from tests.risk.test_gate import NOW, cfg

_ids = itertools.count()


def mk(sym: str = "AAPL", side: Side = Side.BUY, qty: str = "10", t: float = NOW,
       strategy: str = "s1") -> Order:
    ac = {"BTC": AssetClass.CRYPTO, "EURUSD": AssetClass.FX}.get(sym, AssetClass.STOCK)
    return Order(f"g{next(_ids)}", sym, ac, side, D(qty), OrderType.MARKET, None, strategy, t, t)


def gate(**kw) -> RiskGate:
    kw.setdefault("cooldown_after_exit_s", 0)
    kw.setdefault("max_consecutive_losses", 0)
    return RiskGate(cfg(**kw), KillSwitch())


def trade(g: RiskGate, sym: str, side: Side, qty: str, px: str, t: float, fee: str = "0") -> Order:
    o = mk(sym, side, qty, t)
    d = g.check(o, D(px), t)
    assert d, d
    g.on_fill(Fill(o.client_order_id, o.symbol, o.asset_class, side, D(qty), D(px), D(fee), t))
    return o


def round_trip(g: RiskGate, sym: str, entry: str, exit_: str, t: float, fee: str = "0") -> None:
    trade(g, sym, Side.BUY, "10", entry, t, fee)
    trade(g, sym, Side.SELL, "10", exit_, t + 1, fee)


# ---------- reduce-only ----------

def test_reduce_only_config_blocks_entries_allows_reducing():
    g = gate()
    trade(g, "AAPL", Side.BUY, "10", "100", NOW)
    g2 = gate(reduce_only=True)
    g2.restore_state(g.export_state())
    d = g2.check(mk("AAPL", Side.BUY, "1", NOW + 5), D(100), NOW + 5)
    assert not d and d.code == Code.REDUCE_ONLY
    d = g2.check(mk("MSFT", Side.BUY, "1", NOW + 5), D(100), NOW + 5)
    assert not d and d.code == Code.REDUCE_ONLY
    assert g2.check(mk("AAPL", Side.SELL, "4", NOW + 6), D(100), NOW + 6)
    g2.set_reduce_only(None)  # cannot lift config reduce_only
    assert g2.reduce_only_reason
    assert not g2.halted  # reduce-only is not a halt: no flatten-on-halt


def test_reduce_only_rejects_flip_and_short_from_flat():
    g = gate()
    trade(g, "AAPL", Side.BUY, "10", "100", NOW)
    g.set_reduce_only("manual")
    d = g.check(mk("AAPL", Side.SELL, "15", NOW + 1), D(100), NOW + 1)  # would flip to short 5
    assert not d and d.code == Code.REDUCE_ONLY
    d = g.check(mk("MSFT", Side.SELL, "1", NOW + 1), D(100), NOW + 1)  # short from flat
    assert not d and d.code == Code.REDUCE_ONLY
    assert g.check(mk("AAPL", Side.SELL, "10", NOW + 2), D(100), NOW + 2)  # close fully: ok
    g.set_reduce_only(None)
    assert g.check(mk("MSFT", Side.BUY, "1", NOW + 3), D(100), NOW + 3)


def test_reduce_only_file_toggles_live(tmp_path: Path):
    f = tmp_path / "REDUCE_ONLY"
    g = gate(reduce_only_file=f)
    assert g.check(mk(t=NOW), D(100), NOW)
    f.write_text("x")
    d = g.check(mk(t=NOW + 1), D(100), NOW + 1)
    assert not d and d.code == Code.REDUCE_ONLY and str(f) in d.reason
    f.unlink()
    assert g.check(mk("MSFT", t=NOW + 2), D(100), NOW + 2)


def test_reduce_only_does_not_block_daily_loss_flatten():
    g = gate(reduce_only=True, kill_switch_allows_reducing=True)
    g.restore_state({"positions": [{"symbol": "AAPL", "ac": "stock", "qty": "10", "avg": "100"}]})
    [o] = g.flatten_orders(NOW)
    assert g.check(o, D(99), NOW)


# ---------- exit cooldown ----------

def test_cooldown_after_exit_blocks_reentry_only_in_that_symbol():
    g = gate(cooldown_after_exit_s=60)
    round_trip(g, "AAPL", "100", "101", NOW)  # closed at NOW+1
    d = g.check(mk("AAPL", t=NOW + 30), D(100), NOW + 30)
    assert not d and d.code == Code.COOLDOWN
    d = g.check(mk("AAPL", Side.SELL, t=NOW + 30), D(100), NOW + 30)  # short entry too
    assert not d and d.code == Code.COOLDOWN
    assert g.check(mk("MSFT", t=NOW + 30), D(100), NOW + 30)
    assert g.check(mk("AAPL", t=NOW + 62), D(100), NOW + 62)


def test_cooldown_does_not_block_reducing_or_partial_exit():
    g = gate(cooldown_after_exit_s=60)
    trade(g, "AAPL", Side.BUY, "10", "100", NOW)
    trade(g, "AAPL", Side.SELL, "4", "100", NOW + 1)  # partial: no cooldown yet
    assert g.cooldown_left("AAPL", NOW + 2) == 0
    trade(g, "AAPL", Side.BUY, "2", "100", NOW + 2)  # adding is allowed
    trade(g, "AAPL", Side.SELL, "8", "100", NOW + 3)  # closes
    assert g.cooldown_left("AAPL", NOW + 4) == pytest.approx(59)


def test_flip_starts_cooldown():
    g = gate(cooldown_after_exit_s=60)
    trade(g, "AAPL", Side.BUY, "10", "100", NOW)
    trade(g, "AAPL", Side.SELL, "15", "100", NOW + 1)
    assert g.cooldown_left("AAPL", NOW + 1) == 60
    assert g.check(mk("AAPL", Side.BUY, "5", NOW + 2), D(100), NOW + 2)  # covering the short


# ---------- loss-streak pause ----------

def test_loss_streak_pauses_all_entries_then_expires():
    g = gate(max_consecutive_losses=3, loss_streak_pause_s=600)
    round_trip(g, "AAPL", "100", "99", NOW)
    round_trip(g, "MSFT", "100", "99", NOW + 10)
    assert g.loss_streak == 2
    trade(g, "TSLA", Side.BUY, "10", "100", NOW + 20)
    trade(g, "AAPL", Side.BUY, "10", "100", NOW + 20)
    trade(g, "TSLA", Side.SELL, "10", "98", NOW + 21)  # third loss -> pause until NOW+621
    assert g.loss_streak == 0
    d = g.check(mk("MSFT", t=NOW + 100), D(100), NOW + 100)
    assert not d and d.code == Code.LOSS_STREAK and "3 losing trades" in d.reason
    assert g.check(mk("AAPL", Side.SELL, t=NOW + 100), D(100), NOW + 100)  # exits still pass
    assert not g.halted
    assert g.check(mk("MSFT", t=NOW + 622), D(100), NOW + 622)


def test_win_resets_streak_and_fees_count():
    g = gate(max_consecutive_losses=2, loss_streak_pause_s=600)
    round_trip(g, "AAPL", "100", "99", NOW)
    round_trip(g, "MSFT", "100", "101", NOW + 10)  # win
    assert g.loss_streak == 0
    round_trip(g, "AAPL", "100", "100.05", NOW + 20, fee="1")  # +0.5 gross, -2 fees -> loss
    assert g.loss_streak == 1
    round_trip(g, "TSLA", "100", "100", NOW + 30)  # breakeven is not a loss
    assert g.loss_streak == 0


def test_partial_exits_count_as_one_trade():
    g = gate(max_consecutive_losses=2, loss_streak_pause_s=600)
    trade(g, "AAPL", Side.BUY, "10", "100", NOW)
    trade(g, "AAPL", Side.SELL, "5", "99", NOW + 1)
    assert g.loss_streak == 0
    trade(g, "AAPL", Side.SELL, "5", "102", NOW + 5)  # -5 + 10: winning round trip
    assert g.loss_streak == 0


def test_disabled_by_zero():
    g = gate(max_consecutive_losses=0, cooldown_after_exit_s=0)
    for i in range(5):
        round_trip(g, "AAPL", "100", "99", NOW + 10 * i)
    assert g.check(mk("AAPL", t=NOW + 60), D(100), NOW + 60)


def test_config_rejects_streak_without_pause():
    with pytest.raises(ValueError, match="loss_streak_pause_s"):
        cfg(max_consecutive_losses=2, loss_streak_pause_s=0)


# ---------- restart: snapshot and journal replay ----------

def test_guards_survive_export_restore():
    g = gate(cooldown_after_exit_s=60, max_consecutive_losses=2, loss_streak_pause_s=600)
    round_trip(g, "AAPL", "100", "99", NOW)
    trade(g, "MSFT", Side.BUY, "10", "100", NOW + 5)
    trade(g, "MSFT", Side.SELL, "5", "98", NOW + 6)  # open round trip with -10 so far
    g2 = gate(cooldown_after_exit_s=60, max_consecutive_losses=2, loss_streak_pause_s=600)
    g2.restore_state(g.export_state())
    assert g2.cooldown_left("AAPL", NOW + 10) == g.cooldown_left("AAPL", NOW + 10) > 0
    assert g2.loss_streak == 1
    trade(g2, "MSFT", Side.SELL, "5", "100", NOW + 7)  # closes the round trip at -10: 2nd loss
    d = g2.check(mk("TSLA", t=NOW + 8), D(100), NOW + 8)
    assert not d and d.code == Code.LOSS_STREAK
    g3 = gate(cooldown_after_exit_s=60, max_consecutive_losses=2, loss_streak_pause_s=600)
    g3.restore_state(g2.export_state())
    assert g3.pause_reason(NOW + 8)


def test_old_snapshot_without_guard_fields_restores():
    g = gate()
    g.restore_state({"day": "2026-12-12", "realized_today": "0", "sod_unrealized": "0",
                     "positions": []})
    assert g.loss_streak == 0 and g.pause_reason(NOW) is None


def test_journal_replay_rebuilds_cooldown_streak_and_rate_window(tmp_path: Path):
    kw = dict(cooldown_after_exit_s=60, max_consecutive_losses=2, loss_streak_pause_s=600,
              max_orders_per_minute_per_strategy=5)
    g = gate(**kw)
    j = OrderJournal(tmp_path / "orders.jsonl", fsync=False)
    for i, (sym, ex) in enumerate((("AAPL", "99"), ("MSFT", "98"))):
        for side, px, dt in ((Side.BUY, "100", 0), (Side.SELL, ex, 1)):
            t = NOW + 10 * i + dt
            o = mk(sym, side, "10", t)
            assert g.check(o, D(100), t)
            j.intent(o, t)
            f = Fill(o.client_order_id, sym, o.asset_class, side, D(10), D(px), D(0), t)
            g.on_fill(f)
            j.fill(f, True)
            j.done(o.client_order_id, "FILLED")
    st = OrderJournal(tmp_path / "orders.jsonl").load()
    g2 = gate(**kw)
    restore_gate(g2, st)
    assert g2.export_state()["paused_until"] == g.export_state()["paused_until"] > NOW
    assert g2.cooldown_left("MSFT", NOW + 20) == g.cooldown_left("MSFT", NOW + 20)
    t = NOW + 900  # pause over
    assert g2.check(mk("TSLA", t=t), D(100), t)
    # compaction keeps it too
    j.compact(st, g2.export_state())
    g3 = gate(**kw)
    restore_gate(g3, OrderJournal(tmp_path / "orders.jsonl").load())
    assert g3.cooldown_left("MSFT", NOW + 20) > 0


def test_rate_window_restored_from_journal_blocks_crash_loop(tmp_path: Path):
    kw = dict(max_orders_per_minute_per_strategy=3)
    j = OrderJournal(tmp_path / "orders.jsonl", fsync=False)
    for i in range(3):
        j.intent(mk("AAPL", t=NOW + i, qty=str(i + 1)), NOW + i)
    g = gate(**kw)
    restore_gate(g, j.load())
    d = g.check(mk("AAPL", qty="9", t=NOW + 10), D(100), NOW + 10)
    assert not d and d.code == Code.STRATEGY_RATE_LIMIT
    assert g.check(mk("AAPL", qty="9", t=NOW + 61), D(100), NOW + 61)


# ---------- per-order notional caps ----------

def test_order_cap_by_class_and_symbol():
    g = gate(max_order_notional=D(8000),
             max_order_notional_per_class={AssetClass.CRYPTO: D(1000)},
             symbols={"AAPL": {"asset_class": "stock", "max_order_notional": D(500)},
                      "MSFT": {"asset_class": "stock"},
                      "BTC": {"asset_class": "crypto", "max_order_notional": D(5000)}})
    d = g.check(mk("AAPL", qty="6", t=NOW), D(100), NOW)
    assert not d and d.code == Code.ORDER_SIZE and "> 500" in d.reason
    assert g.check(mk("MSFT", qty="60", t=NOW), D(100), NOW)
    d = g.check(mk("BTC", qty="0.03", t=NOW), D(50_000), NOW)  # 1500 > class 1000 (smallest wins)
    assert not d and d.code == Code.ORDER_SIZE and "> 1000" in d.reason
    assert g.check(mk("BTC", qty="0.01", t=NOW), D(50_000), NOW)


def test_order_cap_exempts_reducing():
    g = gate(symbols={"AAPL": {"asset_class": "stock", "max_order_notional": D(500)}})
    g.restore_state({"positions": [{"symbol": "AAPL", "ac": "stock", "qty": "50", "avg": "100"}]})
    assert g.check(mk("AAPL", Side.SELL, "50", NOW), D(100), NOW)


def test_order_cap_config_validation():
    with pytest.raises(ValueError):
        cfg(max_order_notional_per_class={AssetClass.FX: D(0)})


# ---------- per-strategy rate limit ----------

def test_strategy_rate_limit_and_override():
    g = gate(max_orders_per_minute=100, max_orders_per_minute_per_strategy=2,
             strategy_max_orders_per_minute={"fast": 3})
    for i in range(2):
        assert g.check(mk("AAPL", qty=str(i + 1), t=NOW + i, strategy="s1"), D(100), NOW + i)
    d = g.check(mk("AAPL", qty="7", t=NOW + 3, strategy="s1"), D(100), NOW + 3)
    assert not d and d.code == Code.STRATEGY_RATE_LIMIT
    for i in range(3):  # another strategy has its own budget
        assert g.check(mk("MSFT", qty=str(i + 1), t=NOW + 3, strategy="fast"), D(100), NOW + 3)
    d = g.check(mk("MSFT", qty="9", t=NOW + 3, strategy="fast"), D(100), NOW + 3)
    assert not d and d.code == Code.STRATEGY_RATE_LIMIT
    assert g.check(mk("AAPL", qty="8", t=NOW + 61, strategy="s1"), D(100), NOW + 61)


def test_flatten_exempt_from_strategy_limit_but_not_global():
    g = gate(max_orders_per_minute=3, max_orders_per_minute_per_strategy=1)
    g.restore_state({"positions": [{"symbol": s, "ac": "stock", "qty": "1", "avg": "100"}
                                   for s in ("AAPL", "MSFT", "TSLA")]})
    orders = [replace(o, tick_ts=NOW) for o in g.flatten_orders(NOW)]
    assert all(o.strategy_id == FLATTEN_STRATEGY for o in orders)
    assert all(g.check(o, D(100), NOW) for o in orders)
    d = g.check(mk("EURUSD", t=NOW), D(1), NOW)
    assert not d and d.code == Code.RATE_LIMIT


# ---------- fee dust (Binance takes the buy fee in the coin) ----------

def test_exit_leaving_fee_dust_closes_round_trip_for_cooldown_and_streak():
    """MACrossover with buy_fee_in_base sells qty - fee, leaving dust in the gate's position. The
    round trip must still count as closed, or cooldown and loss-streak pause never fire."""
    g = gate(cooldown_after_exit_s=60, max_consecutive_losses=2, loss_streak_pause_s=600)
    trade(g, "BTC", Side.BUY, "0.001", "84000", NOW)
    trade(g, "BTC", Side.SELL, "0.00099", "83900", NOW + 1)  # 0.00001 BTC (~0.84 USD) left
    assert g.positions["BTC"].qty == D("0.00001")
    assert g.cooldown_left("BTC", NOW + 2) == pytest.approx(59)
    assert g.loss_streak == 1
    trade(g, "BTC", Side.BUY, "0.001", "84000", NOW + 70)  # from dust: a new entry
    trade(g, "BTC", Side.SELL, "0.001", "83900", NOW + 71)  # second loss -> pause
    d = g.check(mk("BTC", Side.BUY, "0.001", NOW + 80), D(84000), NOW + 80)
    assert not d and d.code == Code.LOSS_STREAK


def test_flat_dust_notional_zero_keeps_exact_flat_rule():
    g = gate(cooldown_after_exit_s=60, flat_dust_notional=0)
    trade(g, "BTC", Side.BUY, "0.001", "84000", NOW)
    trade(g, "BTC", Side.SELL, "0.00099", "83900", NOW + 1)
    assert g.cooldown_left("BTC", NOW + 2) == 0  # dust still counts as open
    trade(g, "BTC", Side.SELL, "0.00001", "83900", NOW + 3)
    assert g.cooldown_left("BTC", NOW + 4) == pytest.approx(59)


def test_partial_exit_above_dust_is_still_open():
    g = gate(cooldown_after_exit_s=60)
    trade(g, "BTC", Side.BUY, "0.001", "84000", NOW)
    trade(g, "BTC", Side.SELL, "0.0009", "84000", NOW + 1)  # 0.0001 BTC = 8.4 USD > 5 left
    assert g.cooldown_left("BTC", NOW + 2) == 0
