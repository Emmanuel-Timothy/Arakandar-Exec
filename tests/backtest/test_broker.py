from __future__ import annotations

from decimal import Decimal

import pytest

from fluyt.backtest.broker import SimBroker
from fluyt.backtest.config import BacktestConfig
from fluyt.execution.broker import BrokerError, BrokerOrderNotFound
from fluyt.models import AssetClass, Order, OrderType, Side
from tests.fixtures.config import T0, bars

D = Decimal


class Clock:
    def __init__(self, t: float) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def order(cid: str, side: Side, qty: str, limit: str | None = None) -> Order:
    return Order(cid, "BTCUSD", AssetClass.CRYPTO, side, D(qty),
                 OrderType.LIMIT if limit else OrderType.MARKET, D(limit) if limit else None, "t", T0, T0)


def broker(**cfg: object) -> tuple[SimBroker, Clock]:
    c = Clock(T0 + 3600)  # close of bar 0
    base = {"fee_bps": 10, "slippage_bps": 10, "latency_s": 0.25, "max_volume_participation": None,
            "initial_cash": 1000}
    b = SimBroker({"BTCUSD": bars("BTCUSD", ["100", "110", "120"], volume="2")},
                  BacktestConfig(**{**base, **cfg}), c)
    return b, c


async def test_fills_next_bar_open_with_slippage_and_fee() -> None:
    b, _ = broker()
    f = await b.submit_order(order("a", Side.BUY, "1"))
    assert f.price == D("100.1") and f.qty == 1 and f.fee == D("0.1001") and f.ts == T0 + 3600.25
    assert b.cash == D(1000) - D("100.1") - D("0.1001")
    assert await b.submit_order(order("a", Side.BUY, "1")) is f  # idempotent
    assert await b.get_order("a") is f and len(b.fills) == 1
    with pytest.raises(BrokerOrderNotFound):
        await b.get_order("zzz")
    s = await b.submit_order(order("b", Side.SELL, "1"))
    assert s.price == D("99.9") and b.trade_pnls == [D("99.9") - D("100.1")]
    assert b.positions["BTCUSD"].qty == 0
    assert b.equity({"BTCUSD": D(500)}) == b.cash


async def test_latency_can_push_fill_into_a_later_bar() -> None:
    b, _ = broker(latency_s=3700, slippage_bps=0)
    assert (await b.submit_order(order("a", Side.BUY, "1"))).price == D(110)  # bar 2 open


async def test_no_data_at_fill_time_rejects() -> None:
    b, c = broker()
    c.t = T0 + 3 * 3600  # after last bar
    with pytest.raises(BrokerError, match="no market data"):
        await b.submit_order(order("a", Side.BUY, "1"))
    b2, c2 = broker(max_fill_wait_s=60)
    c2.t = T0 - 3600  # an hour before the first bar: too long a wait
    with pytest.raises(BrokerError):
        await b2.submit_order(order("a", Side.BUY, "1"))


async def test_volume_cap_partial_and_no_liquidity() -> None:
    b, _ = broker(max_volume_participation="0.25")
    f = await b.submit_order(order("a", Side.BUY, "1"))
    assert f.qty == D("0.5")  # 25% of volume 2
    b0 = SimBroker({"BTCUSD": bars("BTCUSD", ["1", "1"], volume="0")},
                   BacktestConfig(max_volume_participation=D("0.1")), Clock(T0 + 3600))
    with pytest.raises(BrokerError, match="liquidity"):
        await b0.submit_order(order("a", Side.BUY, "1"))


async def test_spot_rules() -> None:
    b, _ = broker()
    with pytest.raises(BrokerError, match="insufficient BTCUSD"):
        await b.submit_order(order("a", Side.SELL, "1"))
    with pytest.raises(BrokerError, match="insufficient cash"):
        await b.submit_order(order("b", Side.BUY, "10"))
    assert b.fills == [] and b.cash == 1000
    bs, _ = broker(allow_short=True, enforce_cash=False)
    await bs.submit_order(order("a", Side.SELL, "1"))
    await bs.submit_order(order("b", Side.BUY, "20"))
    assert bs.positions["BTCUSD"].qty == 19


async def test_limit_orders_ioc() -> None:
    b, _ = broker()
    with pytest.raises(BrokerError, match="not marketable"):
        await b.submit_order(order("a", Side.BUY, "1", limit="100"))  # fill px 100.1 > 100
    assert (await b.submit_order(order("b", Side.BUY, "1", limit="101"))).price == D("100.1")
    with pytest.raises(BrokerError, match="not marketable"):
        await b.submit_order(order("c", Side.SELL, "1", limit="100"))  # 99.9 < 100


async def test_funding_accrues_on_open_positions_both_sides() -> None:
    b, _ = broker(funding_bps_per_8h=10, enforce_cash=False, allow_short=True, fee_bps=0, slippage_bps=0)
    b.accrue_funding({"BTCUSD": D(100)}, 28800)
    assert b.funding_paid == 0  # flat: nothing
    await b.submit_order(order("s", Side.SELL, "2"))  # short 2 at the next bar open, 100
    b.accrue_funding({"BTCUSD": D(100)}, 28800)  # 200 notional x 0.1% for 8h
    assert b.funding_paid == D("0.2") and b.cash == D(1000) + D(200) - D("0.2")
