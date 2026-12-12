"""OrderIntent -> Order. Shared by live and backtest so both build identical orders."""
from __future__ import annotations

import itertools
import re
import secrets
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from fluyt.models import Order
from fluyt.strategy.base import Bar, OrderIntent

if TYPE_CHECKING:
    from fluyt.config import AppConfig

# Binance newClientOrderId: ^[.A-Za-z0-9:/_-]{1,36}$. Ids must never be reused (adapter refuses).
_CID_OK = re.compile(r"^[.A-Za-z0-9:/_-]{1,36}$")
_ID_PART = re.compile(r"^[A-Za-z0-9_-]{1,10}$")


def new_run_id() -> str:
    """Random per process start, so ids never repeat across restarts."""
    return secrets.token_hex(4)


class OrderFactory:
    """client_order_id = <strategy_id>-<run_id>-<seq>. asset_class from risk.symbols.
    tick_ts = bar.end_ts (the market data the signal used)."""

    def __init__(self, app: AppConfig, strategy_id: str, run_id: str | None = None,
                 clock: Callable[[], float] = time.time) -> None:
        run_id = run_id or new_run_id()
        for name, v in (("strategy_id", strategy_id), ("run_id", run_id)):
            if not _ID_PART.match(v):
                raise ValueError(f"{name} must match [A-Za-z0-9_-]{{1,10}}, got {v!r}")
        self._symbols = app.risk.symbols
        self.strategy_id, self.run_id = strategy_id, run_id
        self._seq = itertools.count(1)
        self._clock = clock

    def build(self, intent: OrderIntent, bar: Bar) -> Order:
        s = self._symbols.get(intent.symbol)
        if s is None:
            raise ValueError(f"{intent.symbol} not in risk.symbols")
        cid = f"{self.strategy_id}-{self.run_id}-{next(self._seq)}"
        if not _CID_OK.match(cid):
            raise ValueError(f"client_order_id too long or invalid: {cid}")
        return Order(
            client_order_id=cid, symbol=intent.symbol, asset_class=s.asset_class, side=intent.side,
            qty=intent.qty, order_type=intent.order_type, limit_price=intent.limit_price,
            strategy_id=self.strategy_id, tick_ts=bar.end_ts, created_ts=self._clock(),
        )
