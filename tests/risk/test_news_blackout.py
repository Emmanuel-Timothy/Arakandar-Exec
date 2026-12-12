"""Risk gate + news blackout: entries blocked, exits never; calendar errors fail closed."""
from __future__ import annotations

from decimal import Decimal as D

from fluyt.models import AssetClass, Fill, Side
from fluyt.risk import KillSwitch, RiskGate
from fluyt.risk.gate import Code
from tests.risk.test_entry_guards import mk
from tests.risk.test_gate import NOW, cfg


class Cal:
    def __init__(self, blocked=(), boom=False):
        self.blocked, self.boom, self.calls = set(blocked), boom, []

    def reason(self, symbol, asset_class, now):
        self.calls.append((symbol, asset_class, now))
        if self.boom:
            raise RuntimeError("bad state")
        return "news blackout: USD FOMC" if symbol in self.blocked else None


def g(cal):
    return RiskGate(cfg(cooldown_after_exit_s=0, max_consecutive_losses=0), KillSwitch(), blackout=cal)


def test_entry_blocked_other_symbols_pass():
    cal = Cal({"EURUSD"})
    gate = g(cal)
    d = gate.check(mk("EURUSD", qty="100"), D("1.1"), NOW)
    assert not d and d.code == Code.NEWS_BLACKOUT and "FOMC" in d.reason
    assert gate.check(mk("AAPL"), D(100), NOW)
    assert ("EURUSD", AssetClass.FX, NOW) in cal.calls


def test_exit_and_reduce_pass_during_blackout_but_not_flip_or_add():
    cal = Cal()
    gate = g(cal)
    o = mk("EURUSD", qty="1000")
    assert gate.check(o, D("1.1"), NOW)
    gate.on_fill(Fill(o.client_order_id, "EURUSD", AssetClass.FX, Side.BUY, D(1000), D("1.1"), D(0), NOW))
    cal.blocked.add("EURUSD")
    assert gate.check(mk("EURUSD", Side.SELL, "400", NOW + 5), D("1.1"), NOW + 5)  # reduce
    assert gate.check(mk("EURUSD", Side.BUY, "10", NOW + 10), D("1.1"), NOW + 10).code == Code.NEWS_BLACKOUT
    assert gate.check(mk("EURUSD", Side.SELL, "2000", NOW + 15), D("1.1"), NOW + 15).code == Code.NEWS_BLACKOUT


def test_calendar_error_blocks_entries_only():
    gate = g(Cal())
    o = mk("AAPL")
    assert gate.check(o, D(100), NOW)
    gate.on_fill(Fill(o.client_order_id, "AAPL", AssetClass.STOCK, Side.BUY, D(10), D(100), D(0), NOW))
    gate.blackout = Cal(boom=True)
    d = gate.check(mk("MSFT", t=NOW + 3), D(100), NOW + 3)
    assert d.code == Code.NEWS_BLACKOUT and "calendar error" in d.reason
    assert gate.check(mk("AAPL", Side.SELL, "10", NOW + 6), D(100), NOW + 6)


def test_no_calendar_is_unchanged():
    assert g(None).check(mk("EURUSD", qty="100"), D("1.1"), NOW)
