"""Kill switch persistence, trading-day keys, gate state export/restore."""
from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal as D

import pytest

from fluyt.risk import KillSwitch, RiskGate
from fluyt.risk.day import day_key, parse_hhmm
from tests.risk.test_gate import NOW, cfg, fill_for, order


def test_persisted_trip_writes_sentinel_and_survives_restart(tmp_path):
    f = tmp_path / "KILL"
    k = KillSwitch(f, persist=True)
    k.trip("unknown order state")
    assert f.exists() and "unknown order state" in f.read_text()
    assert KillSwitch(f).is_tripped  # a fresh process starts halted
    with pytest.raises(RuntimeError, match="remove"):
        k.reset()
    f.unlink()
    k.reset()
    assert not k.is_tripped


def test_non_persisted_trip_leaves_no_file(tmp_path):
    f = tmp_path / "KILL"
    KillSwitch(f).trip("x")
    assert not f.exists()


def test_persist_failure_still_trips(tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("")
    k = KillSwitch(blocker / "KILL", persist=True)  # parent is a file: cannot write
    k.trip("x")
    assert k.is_tripped


def ts(*a: int) -> float:
    return datetime(*a, tzinfo=UTC).timestamp()


def test_day_key_rollover():
    assert day_key(ts(2026, 3, 1, 23, 59)) == "2026-03-01"
    assert day_key(ts(2026, 3, 2, 0, 0)) == "2026-03-02"
    assert day_key(ts(2026, 3, 1, 21, 59), "22:00") == "2026-03-01"
    assert day_key(ts(2026, 3, 1, 22, 0), "22:00") == "2026-03-02"


@pytest.mark.parametrize("bad", ["24:00", "7:5", "noon", "12:60"])
def test_bad_rollover_rejected(bad):
    with pytest.raises(ValueError):
        parse_hhmm(bad)
    with pytest.raises(ValueError):
        cfg(day_rollover_utc=bad)


def test_export_restore_roundtrip_and_reset_day_returns_sod():
    g = RiskGate(cfg(), KillSwitch())
    b = order("BTC", qty="0.02")
    g.check(b, D(50000), NOW)
    g.on_fill(fill_for(b, "50000", fee="2"))
    g.update_price("BTC", D(51000), NOW)
    sod = g.reset_day(NOW, "2026-12-12")
    assert sod == D(20) and g.day == "2026-12-12"
    st = g.export_state()
    g2 = RiskGate(cfg(), KillSwitch())
    g2.restore_state(st)
    assert g2.export_state() == st
    assert g2.positions["BTC"].qty == D("0.02")
