from __future__ import annotations

from datetime import datetime

import pytest

from fluyt.markets import NY, is_open


def ny(y: int, m: int, d: int, h: int, mi: int = 0) -> float:
    return datetime(y, m, d, h, mi, tzinfo=NY).timestamp()


@pytest.mark.parametrize("ts,fx,metals", [
    (ny(2026, 1, 2, 16, 59), True, True),    # Friday before close
    (ny(2026, 1, 2, 17, 0), False, False),   # Friday close
    (ny(2026, 1, 3, 12), False, False),      # Saturday
    (ny(2026, 1, 4, 16, 59), False, False),  # Sunday before open
    (ny(2026, 1, 4, 17, 30), True, False),   # Sunday: FX open, metals not yet
    (ny(2026, 1, 4, 18, 0), True, True),
    (ny(2026, 1, 6, 17, 30), True, False),   # Tuesday metals daily break
    (ny(2026, 7, 10, 16, 59), True, True),   # summer (EDT) Friday
    (ny(2026, 7, 10, 17, 1), False, False),
])
def test_sessions(ts, fx, metals):
    assert is_open("fx", ts) is fx
    assert is_open("metals", ts) is metals
    assert is_open("24x7", ts)


def test_open_grace_counts_first_minutes_as_closed():
    assert not is_open("fx", ny(2026, 1, 4, 17, 5), open_grace_s=600)
    assert is_open("fx", ny(2026, 1, 4, 17, 11), open_grace_s=600)
    assert is_open("fx", ny(2026, 1, 5, 9), open_grace_s=600)
