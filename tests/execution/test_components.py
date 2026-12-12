from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path

import yaml

import pytest

from fluyt.execution import ExecutorConfig, LogSink, PaperBroker
from fluyt.execution.broker import BrokerError, BrokerOrderNotFound, TransientBrokerError, call_with_retry
from fluyt.config import load_config
from fluyt.models import OrderType, Side
from tests.execution.conftest import Clock, Prices, mk_order


# ---- config ----
EXAMPLE = Path(__file__).resolve().parents[2] / "config" / "fluyt.example.yaml"


def test_executor_config_defaults():
    c = ExecutorConfig()
    assert c.flatten_on_kill is False and c.queue_maxsize > 0


def test_executor_section_loads_from_app_config():
    app = load_config(EXAMPLE, env={})
    assert app.executor.broker_timeout_s == 5 and app.is_live is False


def test_executor_section_optional_and_strict(tmp_path):
    raw = yaml.safe_load(EXAMPLE.read_text())
    raw.pop("executor")
    f = tmp_path / "a.yaml"
    f.write_text(yaml.safe_dump(raw))
    assert load_config(f, env={}).executor == ExecutorConfig()
    raw["executor"] = {"queue_maxsze": 5}
    f.write_text(yaml.safe_dump(raw))
    with pytest.raises(ValueError):
        load_config(f, env={})
    with pytest.raises(ValueError):
        ExecutorConfig(broker_timeout_s=0)


# ---- retry wrapper ----
def test_retry_backoff_and_give_up():
    calls = 0

    async def fn():
        nonlocal calls
        calls += 1
        raise TransientBrokerError("x")

    with pytest.raises(TransientBrokerError):
        asyncio.run(call_with_retry(fn, timeout=1, retries=3, backoff_base=0.001,
                                    backoff_max=0.001, retry_on_timeout=False))
    assert calls == 4


def test_retry_does_not_retry_definitive_or_timeout():
    calls = 0

    async def rej():
        nonlocal calls
        calls += 1
        raise BrokerError("no")

    async def slow():
        nonlocal calls
        calls += 1
        await asyncio.sleep(1)

    kw = dict(timeout=0.01, retries=3, backoff_base=0, backoff_max=0, retry_on_timeout=False)
    with pytest.raises(BrokerError):
        asyncio.run(call_with_retry(rej, **kw))
    with pytest.raises(TimeoutError):
        asyncio.run(call_with_retry(slow, **kw))
    assert calls == 2


# ---- paper broker ----
def test_paper_broker_limits_idempotency_fees():
    c = Clock()
    p = Prices(c)
    p.set("XAUUSD", "100")
    b = PaperBroker(p, slippage_bps=Decimal("10"), fee_bps=Decimal("10"))

    async def go():
        o = mk_order(c, cid="p1", qty="2")
        f1 = await b.submit_order(o)
        assert f1.price == Decimal("100.1") and f1.fee == Decimal("100.1") * 2 * Decimal("0.001")
        assert await b.submit_order(o) is f1 and await b.get_order("p1") is f1
        with pytest.raises(BrokerOrderNotFound):
            await b.get_order("nope")
        with pytest.raises(BrokerError, match="IOC"):
            await b.submit_order(mk_order(c, otype=OrderType.LIMIT, limit="100"))
        s = await b.submit_order(mk_order(c, side=Side.SELL, otype=OrderType.LIMIT, limit="99"))
        assert s.price == Decimal("99.9")
        with pytest.raises(BrokerError):
            await b.submit_order(mk_order(c, symbol="NOPE"))

    asyncio.run(go())
    assert b.is_live is False


# ---- log sink ----
def test_log_sink_never_blocks_when_full(tmp_path):
    async def go():
        s = LogSink(tmp_path / "l.jsonl", maxsize=2)
        for _ in range(5):
            s.emit("e", x=Decimal("1"))
        assert s.dropped == 3
        s.start()
        await s.close()
        return (tmp_path / "l.jsonl").read_text().count("\n")

    assert asyncio.run(go()) == 2


def test_paper_broker_fill_carries_quote_price_with_same_slippage():
    import asyncio as _a
    from decimal import Decimal as _D
    from fluyt.execution import PaperBroker, Quote
    from fluyt.models import AssetClass as _AC, Order as _O, OrderType as _OT, Side as _S

    class P:
        def latest(self, s):
            return Quote(_D("0.66"), 1.0, _D("100"))
    b = PaperBroker(P(), slippage_bps=_D(10), fee_bps=_D(0))
    f = _a.run(b.submit_order(_O("c", "AUDJPY", _AC.FX, _S.BUY, _D(1), _OT.MARKET, None, "s", 1.0, 1.0)))
    assert f.price == _D("0.66") * _D("1.001") and f.quote_price == _D("100") * _D("1.001")
