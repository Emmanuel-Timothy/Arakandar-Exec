"""Effective-leverage cap (risk.leverage): gross notional / equity, independent of broker margin."""
from __future__ import annotations

from decimal import Decimal as D

import pytest
from pydantic import ValidationError

from fluyt.models import AccountState, AssetClass, Side
from fluyt.risk import KillSwitch, RiskGate
from fluyt.risk.gate import Code
from tests.risk.test_entry_guards import mk, trade
from tests.risk.test_gate import NOW, cfg

LEV = {"capital": D(10_000), "max_effective_leverage": D("1.5")}


def gate(**lev) -> RiskGate:
    big = {c: D(100_000) for c in AssetClass}
    return RiskGate(cfg(cooldown_after_exit_s=0, max_consecutive_losses=0, max_daily_loss=D(100_000),
                        max_order_notional=D(100_000), max_total_exposure=D(100_000),
                        max_position_notional_per_asset=big, max_position_notional_per_class=big,
                        leverage={**LEV, **lev}), KillSwitch())


def acct(equity: str, ts: float = NOW, level: str | None = None) -> AccountState:
    return AccountState(D(equity), D(0), ts, D(level) if level is not None else None)


def test_off_by_default_and_old_limits_unchanged():
    g = RiskGate(cfg(), KillSwitch())
    assert g.equity(NOW) is None and g.effective_leverage(NOW) is None and g.leverage_status(NOW) is None
    assert g.check(mk("AAPL", Side.BUY, "70", NOW), D(100), NOW)  # 7k: only the old caps apply


def test_cap_counts_all_symbols_and_pending_orders():
    g = gate()
    trade(g, "AAPL", Side.BUY, "80", "100", NOW)  # 8k open
    assert g.effective_leverage(NOW) == D("0.8")
    assert g.check(mk("MSFT", Side.BUY, "50", NOW), D(100), NOW)  # 13k (pending)
    d = g.check(mk("TSLA", Side.BUY, "30", NOW), D(100), NOW)  # 16k > 15k
    assert not d and d.code == Code.EFFECTIVE_LEVERAGE and "1.60x" in d.reason
    assert g.check(mk("TSLA", Side.BUY, "20", NOW), D(100), NOW)  # exactly 15k: allowed


def test_shorts_count_gross_and_exits_always_pass():
    g = gate(max_effective_leverage=D(1))
    trade(g, "AAPL", Side.SELL, "60", "100", NOW)  # short 6k
    d = g.check(mk("MSFT", Side.BUY, "50", NOW), D(100), NOW)  # long 5k does not net it off
    assert not d and d.code == Code.EFFECTIVE_LEVERAGE
    # losses push leverage above the cap; buying back (reducing) still passes
    g.update_price("AAPL", D(150), NOW)  # -3k: equity 7k, 9k gross -> 1.29x
    assert g.effective_leverage(NOW) > 1
    assert g.check(mk("AAPL", Side.BUY, "60", NOW), D(150), NOW)


def test_flip_is_checked_as_an_entry():
    g = gate()
    trade(g, "AAPL", Side.BUY, "100", "100", NOW)  # 10k
    d = g.check(mk("AAPL", Side.SELL, "260", NOW), D(100), NOW)  # -> short 16k
    assert not d and d.code == Code.EFFECTIVE_LEVERAGE


def test_equity_includes_realized_and_unrealized_pnl():
    g = gate()
    trade(g, "AAPL", Side.BUY, "100", "100", NOW)
    trade(g, "AAPL", Side.SELL, "100", "80", NOW + 1, fee="10")  # -2,010 realized
    assert g.realized_total == D(-2010)
    assert g.equity(NOW) == D(7990)
    d = g.check(mk("MSFT", Side.BUY, "120", NOW + 2), D(100), NOW + 2)  # 12k / 7,990 = 1.50x+
    assert not d and d.code == Code.EFFECTIVE_LEVERAGE
    g.reset_day(NOW + 3, "d2")  # realized_today resets, realized_total does not
    assert g.equity(NOW + 3) == D(7990)


def test_broker_equity_used_only_when_lower_and_fresh():
    g = gate()
    g.update_account(acct("1000000"))  # a big broker balance never raises the cap
    assert g.equity(NOW) == D(10_000)
    g.update_account(acct("4000"))
    assert g.equity(NOW) == D(4000)
    d = g.check(mk("AAPL", Side.BUY, "61", NOW), D(100), NOW)
    assert not d and d.code == Code.EFFECTIVE_LEVERAGE
    assert g.equity(NOW + 121) == D(10_000)  # stale snapshot ignored


def test_require_broker_equity_blocks_entries_without_fresh_snapshot():
    g = gate(require_broker_equity=True)
    d = g.check(mk("AAPL", Side.BUY, "1", NOW), D(100), NOW)
    assert not d and d.code == Code.ACCOUNT_DATA and "none yet" in d.reason
    g.update_account(acct("10000", NOW - 200))
    d = g.check(mk("AAPL", Side.BUY, "1", NOW), D(100), NOW)
    assert not d and d.code == Code.ACCOUNT_DATA and "200s old" in d.reason
    g.update_account(acct("10000"))
    trade(g, "AAPL", Side.BUY, "10", "100", NOW)
    g.update_account(acct("10000", NOW - 500))  # stale again: exit still passes
    assert g.check(mk("AAPL", Side.SELL, "10", NOW), D(100), NOW)


def test_low_margin_level_blocks_entries():
    g = gate()
    trade(g, "AAPL", Side.BUY, "10", "100", NOW)
    g.update_account(acct("10000", level="900"))
    d = g.check(mk("MSFT", Side.BUY, "1", NOW), D(100), NOW)
    assert not d and d.code == Code.MARGIN_LEVEL
    assert g.check(mk("AAPL", Side.SELL, "5", NOW), D(100), NOW)
    g.update_account(acct("10000", level="6700"))
    assert g.check(mk("MSFT", Side.BUY, "1", NOW), D(100), NOW)


def test_zero_equity_rejects_entries():
    g = gate()
    g.update_account(acct("0"))
    d = g.check(mk("AAPL", Side.BUY, "1", NOW), D(100), NOW)
    assert not d and d.code == Code.EFFECTIVE_LEVERAGE and "<= 0" in d.reason


def test_malformed_account_ignored():
    g = gate()
    g.update_account(AccountState(D("NaN"), D(0), NOW))
    assert g.equity(NOW) == D(10_000)


def test_status_for_monitor():
    g = gate()
    trade(g, "AAPL", Side.BUY, "50", "100", NOW)
    g.update_account(AccountState(D(10_000), D(50), NOW, D(20_000), D(50)))
    st = g.leverage_status(NOW + 10)
    assert st is not None
    assert st["leverage"] == D("0.5") and st["max"] == D("1.5") and st["margin_level_pct"] == D(20_000)
    assert st["account_fresh"] and st["account_age_s"] == 10


def test_realized_total_survives_restart():
    g = gate()
    trade(g, "AAPL", Side.BUY, "100", "100", NOW)
    trade(g, "AAPL", Side.SELL, "100", "90", NOW + 1)
    g2 = gate()
    g2.restore_state(g.export_state())
    assert g2.realized_total == D(-1000) and g2.equity(NOW) == D(9000)
    del_key = {k: v for k, v in g.export_state().items() if k != "realized_total"}
    g3 = gate()
    g3.restore_state(del_key)  # snapshot from before this field: starts at 0
    assert g3.realized_total == 0


@pytest.mark.parametrize("bad", [{"capital": D(0)}, {"max_effective_leverage": D(6)},
                                 {"max_effective_leverage": D(0)}])
def test_config_validation(bad):
    with pytest.raises(ValidationError):
        cfg(leverage={**LEV, **bad})
