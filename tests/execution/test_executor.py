from __future__ import annotations

import asyncio
import json
import threading
from decimal import Decimal

import pytest

from fluyt.execution import ExecStatus
from fluyt.execution.broker import BrokerError, BrokerOrderNotFound, TransientBrokerError
from fluyt.models import Side
from tests.execution.conftest import ScriptBroker


def run(coro):  # no pytest-asyncio dependency
    return asyncio.run(coro)


def test_paper_fill_happy_path(paper_harness):
    h = paper_harness()

    async def body(h):
        r = await h.ex.submit(h.order(qty="2"))
        assert r.status is ExecStatus.FILLED and r.fill.qty == Decimal("2")
        assert r.fill.price > Decimal("100")  # buy pays slippage
        assert len(h.gate.fills) == 1 and not h.gate.released

    run(h.run(body))
    events = [json.loads(l)["event"] for l in open(h.cfg.log_path)]
    assert {"executor_started", "order_queued", "order_submit", "order_filled"} <= set(events)


def test_risk_reject_never_reaches_broker(harness):
    h = harness()
    h.gate.approve = False

    async def body(h):
        r = await h.ex.submit(h.order())
        assert r.status is ExecStatus.REJECTED and r.reason == "risk: limit"

    run(h.run(body))
    assert h.broker.submits == [] and h.gate.released == []


@pytest.mark.parametrize("case", ["stale_quote", "future_quote", "no_price", "nan_price"])
def test_bad_market_data_rejected(harness, case):
    h = harness(max_quote_age_s=2)

    async def body(h):
        if case == "stale_quote":
            h.prices.set("XAUUSD", "100", age=2.5)
        elif case == "future_quote":
            h.prices.set("XAUUSD", "100", age=-2.5)
        elif case == "nan_price":
            h.prices.set("XAUUSD", "NaN")
        else:
            h.prices.quotes.clear()
        r = await h.ex.submit(h.order())
        assert r.status is ExecStatus.REJECTED

    run(h.run(body))
    assert h.broker.submits == [] and h.gate.checked == []


def test_duplicate_client_order_id_rejected(harness):
    h = harness()

    async def body(h):
        a = await h.ex.submit(h.order(cid="dup"))
        b = await h.ex.submit(h.order(cid="dup"))
        assert a.status is ExecStatus.FILLED
        assert b.status is ExecStatus.REJECTED and "duplicate" in b.reason

    run(h.run(body))
    assert len(h.broker.submits) == 1


def test_duplicate_rejected_even_if_first_was_rejected(harness):
    h = harness()

    async def body(h):
        h.prices.set("XAUUSD", "100", age=60)
        assert (await h.ex.submit(h.order(cid="x"))).status is ExecStatus.REJECTED
        h.prices.set("XAUUSD", "100")
        r = await h.ex.submit(h.order(cid="x"))
        assert "duplicate" in r.reason

    run(h.run(body))


def test_queue_full_rejects(harness):
    h = harness(queue_maxsize=2)

    async def body(h):
        futs = [h.ex.submit(h.order()) for _ in range(3)]  # consumer hasn't run yet
        assert futs[2].done() and futs[2].result().reason == "order queue full"
        for f in futs[:2]:
            assert (await f).status is ExecStatus.FILLED

    run(h.run(body))


def test_orders_processed_one_at_a_time(harness):
    h = harness()
    h.broker.delay = 0.01

    async def body(h):
        rs = await asyncio.gather(*[h.ex.submit(h.order()) for _ in range(5)])
        assert all(r.status is ExecStatus.FILLED for r in rs)

    run(h.run(body))
    assert h.broker.max_inflight == 1


def test_second_consumer_refused(harness):
    h = harness()

    async def body(h):
        await asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="one consumer"):
            await h.ex.run()

    run(h.run(body))


def test_live_broker_requires_live_flag(harness):
    h = harness()
    h.broker.is_live = True
    with pytest.raises(RuntimeError, match="not live"):
        h.make_executor()
    h.make_executor(live=True)  # allowed only when config says live


def test_kill_switch_blocks_and_cancels(harness):
    h = harness()

    async def body(h):
        h.broker.delay = 0.02
        first = h.ex.submit(h.order())
        queued = h.ex.submit(h.order())
        await asyncio.sleep(0.005)
        h.kill.trip("manual")
        assert (await first).status is ExecStatus.FILLED  # already at broker
        r = await queued
        assert r.status is ExecStatus.REJECTED and "kill switch" in r.reason
        late = await h.ex.submit(h.order())
        assert late.status is ExecStatus.REJECTED
        await asyncio.sleep(0.01)
        assert h.broker.cancel_alls == 1

    run(h.run(body))
    assert len(h.broker.submits) == 1


def test_kill_switch_from_other_thread(harness):
    h = harness()

    async def body(h):
        await asyncio.sleep(0)
        t = threading.Thread(target=h.kill.trip, args=("signal",))
        t.start()
        t.join()
        await asyncio.sleep(0.02)
        assert h.broker.cancel_alls == 1

    run(h.run(body))


def test_kill_switch_reset_rearms(harness):
    h = harness()

    async def body(h):
        await asyncio.sleep(0)
        h.kill.trip("a")
        await asyncio.sleep(0.01)
        h.kill.reset()
        assert (await h.ex.submit(h.order())).status is ExecStatus.FILLED
        await asyncio.sleep(0.02)
        h.kill.trip("b")
        await asyncio.sleep(0.01)
        assert h.broker.cancel_alls == 2

    run(h.run(body))


def test_transient_errors_retried_then_fill(harness):
    h = harness()
    h.broker.submit_script = [TransientBrokerError("503"), TransientBrokerError("503")]

    async def body(h):
        assert (await h.ex.submit(h.order())).status is ExecStatus.FILLED

    run(h.run(body))
    assert len(h.broker.submits) == 3


def test_transient_errors_exhausted_fail_and_release(harness):
    h = harness()
    h.broker.submit_script = [TransientBrokerError("503")] * 3

    async def body(h):
        r = await h.ex.submit(h.order())
        assert r.status is ExecStatus.FAILED

    run(h.run(body))
    assert len(h.broker.submits) == 3 and len(h.gate.released) == 1 and not h.kill.is_tripped


def test_definitive_reject_not_retried(harness):
    h = harness()
    h.broker.submit_script = [BrokerError("insufficient margin")]

    async def body(h):
        r = await h.ex.submit(h.order())
        assert r.status is ExecStatus.REJECTED and "insufficient margin" in r.reason

    run(h.run(body))
    assert len(h.broker.submits) == 1 and len(h.gate.released) == 1


def test_timeout_reconciles_to_fill_without_resubmit(harness):
    h = harness()
    h.broker.submit_script = ["hang"]
    h.broker.get_script = [lambda _: None]  # placeholder replaced below

    async def body(h):
        o = h.order()
        h.broker.get_script = [lambda _: ScriptBroker.fill_for(o)]
        r = await h.ex.submit(o)
        assert r.status is ExecStatus.FILLED

    run(h.run(body))
    assert len(h.broker.submits) == 1 and h.broker.gets == 1 and len(h.gate.fills) == 1
    assert not h.kill.is_tripped


def test_timeout_not_found_fails_and_releases(harness):
    h = harness()
    h.broker.submit_script = ["hang"]
    h.broker.get_script = [BrokerOrderNotFound("x")]

    async def body(h):
        assert (await h.ex.submit(h.order())).status is ExecStatus.FAILED

    run(h.run(body))
    assert len(h.broker.submits) == 1 and len(h.gate.released) == 1 and not h.kill.is_tripped


@pytest.mark.parametrize("get_steps", [["hang"] * 3, [lambda _: None]])
def test_unresolved_state_trips_kill_switch(harness, get_steps):
    h = harness()
    h.broker.submit_script = ["hang"]
    h.broker.get_script = list(get_steps)

    async def body(h):
        r = await h.ex.submit(h.order())
        assert r.status is ExecStatus.UNKNOWN
        assert (await h.ex.submit(h.order())).status is ExecStatus.REJECTED

    run(h.run(body))
    assert h.kill.is_tripped and h.gate.released == [] and h.gate.fills == []


def test_unexpected_broker_exception_is_reconciled(harness):
    h = harness()
    h.broker.submit_script = [ConnectionResetError("mid-flight")]
    h.broker.get_script = [BrokerOrderNotFound("x")]

    async def body(h):
        assert (await h.ex.submit(h.order())).status is ExecStatus.FAILED

    run(h.run(body))
    assert h.broker.gets == 1


def test_risk_gate_exception_trips_kill(harness):
    h = harness()
    h.gate.raise_on_check = True

    async def body(h):
        assert (await h.ex.submit(h.order())).status is ExecStatus.REJECTED

    run(h.run(body))
    assert h.kill.is_tripped and h.broker.submits == []


def test_fill_mismatch_trips_kill_but_records_position(harness):
    h = harness()

    async def body(h):
        o = h.order(qty="1")
        h.broker.submit_script = [lambda _: ScriptBroker.fill_for(o, qty=Decimal("5"))]
        await h.ex.submit(o)

    run(h.run(body))
    assert h.kill.is_tripped and len(h.gate.fills) == 1


def test_partial_fill_reported(harness):
    h = harness()

    async def body(h):
        o = h.order(qty="4")
        h.broker.submit_script = [lambda _: ScriptBroker.fill_for(o, qty=Decimal("1"))]
        r = await h.ex.submit(o)
        assert r.status is ExecStatus.FILLED and r.reason == "partial"

    run(h.run(body))
    assert not h.kill.is_tripped


def test_halt_flattens_when_configured(harness):
    h = harness(flatten_on_daily_loss=True)

    async def body(h):
        h.gate.halted = True
        h.gate.flatten = [h.order(side=Side.SELL)]
        await h.ex.submit(h.order())
        await asyncio.sleep(0.02)

    run(h.run(body))
    assert [o.side for o in h.broker.submits] == [Side.BUY, Side.SELL]


def test_halt_no_flatten_by_default(harness):
    h = harness()

    async def body(h):
        h.gate.halted = True
        h.gate.flatten = [h.order(side=Side.SELL)]
        await h.ex.submit(h.order())
        await asyncio.sleep(0.02)

    run(h.run(body))
    assert len(h.broker.submits) == 1


@pytest.mark.parametrize("flatten_on_kill,expected", [(False, 0), (True, 1)])
def test_kill_flatten_only_when_configured(harness, flatten_on_kill, expected):
    h = harness(flatten_on_kill=flatten_on_kill)

    async def body(h):
        await asyncio.sleep(0)
        h.gate.flatten = [h.order(side=Side.SELL)]
        h.kill.trip("manual")
        await asyncio.sleep(0.03)

    run(h.run(body))
    assert len(h.broker.submits) == expected
    assert len(h.gate.checked) == expected  # flatten still goes through the risk gate


def test_stop_rejects_pending(harness):
    h = harness()
    h.broker.delay = 0.02

    async def body(h):
        a = h.ex.submit(h.order())
        b = h.ex.submit(h.order())
        await asyncio.sleep(0.005)
        await h.ex.stop()
        assert (await a).status is ExecStatus.FILLED
        assert (await b).status is ExecStatus.REJECTED
        assert (await h.ex.submit(h.order())).status is ExecStatus.REJECTED

    run(h.run(body))


def test_kill_switch_sentinel_file(harness, tmp_path):
    from fluyt.risk import KillSwitch

    h = harness()
    sentinel = tmp_path / "KILL"
    h.kill = KillSwitch(sentinel)
    h.ex = h.make_executor()

    async def body(h):
        assert (await h.ex.submit(h.order())).status is ExecStatus.FILLED
        sentinel.touch()
        r = await h.ex.submit(h.order())
        assert r.status is ExecStatus.REJECTED and "sentinel" in r.reason
        await asyncio.sleep(0.02)
        assert h.broker.cancel_alls == 1

    run(h.run(body))
