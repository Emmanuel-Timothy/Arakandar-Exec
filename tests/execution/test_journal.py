"""Order journal file format + executor journaling (intent before send, outcome after)."""
from __future__ import annotations

import asyncio
import json
from decimal import Decimal

import pytest

from fluyt.execution import ExecStatus
from fluyt.execution.journal import JournalError, OrderJournal
from tests.execution.conftest import T0, Clock, ScriptBroker, mk_order


def run(coro):
    return asyncio.run(coro)


def recs(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


# ---- file format ------------------------------------------------------------------------------
def test_roundtrip_intent_fill_done(tmp_path):
    j = OrderJournal(tmp_path / "j.jsonl")
    c = Clock()
    a, b = mk_order(c, cid="a1", limit=None), mk_order(c, cid="b1")
    j.intent(a, T0)
    j.intent(b, T0 + 1)
    f = ScriptBroker.fill_for(a, "101.5")
    j.fill(f, True)
    j.done("a1", "FILLED")
    j.close()
    st = OrderJournal(tmp_path / "j.jsonl").load()
    assert list(st.ids) == ["a1", "b1"]
    assert list(st.open) == ["b1"] and st.open["b1"].order == b and st.open["b1"].ts == T0 + 1
    fills = [e for e in st.events if e["t"] == "fill"]
    assert fills[0]["fill"]["price"] == "101.5"
    assert [e["t"] for e in st.events if e["t"] == "intent"]  # intents feed the rate limits


def test_open_orders_tracked_in_memory(tmp_path):
    j = OrderJournal(tmp_path / "j.jsonl")
    o = mk_order(Clock(), cid="x")
    j.intent(o, T0)
    assert [oo.order.client_order_id for oo in j.open_orders()] == ["x"]
    j.done("x", "REJECTED", "nope")
    assert j.open_orders() == []


def test_torn_last_line_is_ignored(tmp_path):
    p = tmp_path / "j.jsonl"
    j = OrderJournal(p)
    j.intent(mk_order(Clock(), cid="ok"), T0)
    j.close()
    with p.open("a") as f:
        f.write('{"t":"intent","ts":1,"order":{"cid":"tor')  # crash mid-write
    st = OrderJournal(p).load()
    assert list(st.ids) == ["ok"]


def test_corrupt_middle_line_refuses(tmp_path):
    p = tmp_path / "j.jsonl"
    j = OrderJournal(p)
    j.intent(mk_order(Clock(), cid="a"), T0)
    j.close()
    with p.open("a") as f:
        f.write("garbage\n")
    OrderJournal(p).intent(mk_order(Clock(), cid="b"), T0)
    with pytest.raises(JournalError, match="line 2"):
        OrderJournal(p).load()


def test_compact_keeps_ids_open_orders_and_gate_state(tmp_path):
    p = tmp_path / "j.jsonl"
    j = OrderJournal(p)
    c = Clock()
    j.intent(mk_order(c, cid="done1"), T0)
    j.done("done1", "FILLED")
    j.intent(mk_order(c, cid="open1"), T0)
    j.day("2026-12-12", T0, Decimal("0"))
    st = j.load()
    j.compact(st, {"day": "2026-12-12", "positions": [], "realized_today": "-3",
                   "sod_unrealized": "0"})
    assert [r["t"] for r in recs(p)] == ["snapshot"]
    j.intent(mk_order(c, cid="after"), T0)  # appends after the snapshot
    st2 = OrderJournal(p).load()
    assert list(st2.ids) == ["done1", "open1", "after"]
    assert set(st2.open) == {"open1", "after"}
    assert st2.gate["realized_today"] == "-3" and st2.last_day == "2026-12-12"
    assert [e["t"] for e in st2.events] == ["intent"]  # only the post-snapshot intent


def test_second_instance_is_locked_out(tmp_path):
    a, b = OrderJournal(tmp_path / "j.jsonl"), OrderJournal(tmp_path / "j.jsonl")
    a.lock()
    with pytest.raises(JournalError, match="another running"):
        b.lock()
    a.close()
    b.lock()  # released on close
    b.close()


def test_write_failure_raises_journal_error(tmp_path):
    (tmp_path / "dir").mkdir()
    j = OrderJournal(tmp_path / "dir")  # a directory: cannot be opened for append
    with pytest.raises(JournalError):
        j.intent(mk_order(Clock(), cid="z"), T0)


# ---- executor integration ---------------------------------------------------------------------
def test_intent_is_on_disk_before_broker_call_and_outcome_after(harness, tmp_path):
    h = harness()
    p = tmp_path / "orders.jsonl"
    h.ex = h.make_executor(journal=OrderJournal(p))
    seen_at_submit: list[list[str]] = []

    def check(o):
        seen_at_submit.append([r["t"] for r in recs(p)])
        return ScriptBroker.fill_for(o)
    h.broker.submit_script = [check]

    async def body(h):
        r = await h.ex.submit(h.order(cid="j1"))
        assert r.status is ExecStatus.FILLED

    run(h.run(body))
    assert seen_at_submit == [["intent"]]
    assert [r["t"] for r in recs(p)] == ["intent", "fill", "done"]
    assert recs(p)[2]["status"] == "FILLED"


def test_rejects_journaled_as_done_risk_rejects_not_at_all(harness, tmp_path):
    from fluyt.execution.broker import BrokerError
    h = harness()
    p = tmp_path / "orders.jsonl"
    h.ex = h.make_executor(journal=OrderJournal(p))
    h.broker.submit_script = [BrokerError("insufficient balance")]

    async def body(h):
        assert (await h.ex.submit(h.order(cid="r1"))).status is ExecStatus.REJECTED
        h.gate.approve = False
        assert (await h.ex.submit(h.order(cid="r2"))).status is ExecStatus.REJECTED

    run(h.run(body))
    assert [(r["t"], r.get("cid") or r["order"]["cid"]) for r in recs(p)] == [
        ("intent", "r1"), ("done", "r1")]


def test_journal_failure_blocks_send_and_trips_kill(harness, tmp_path):
    h = harness()
    (tmp_path / "isdir").mkdir()
    h.ex = h.make_executor(journal=OrderJournal(tmp_path / "isdir"))

    async def body(h):
        r = await h.ex.submit(h.order(cid="nf"))
        assert r.status is ExecStatus.REJECTED and "journal" in r.reason

    run(h.run(body))
    assert h.broker.submits == []
    assert h.kill.is_tripped and "journal" in h.kill.reason
    assert [o.client_order_id for o in h.gate.released] == ["nf"]  # reservation released


def test_ids_from_previous_runs_are_never_reused(harness):
    h = harness()
    h.ex = h.make_executor(seen_ids=["old-1", "old-2"])

    async def body(h):
        r = await h.ex.submit(h.order(cid="old-2"))
        assert r.status is ExecStatus.REJECTED and "duplicate" in r.reason

    run(h.run(body))
    assert h.broker.submits == [] and h.gate.checked == []


def test_unknown_stays_open_then_resolve_late_applies_fill(harness, tmp_path):
    h = harness()
    j = OrderJournal(tmp_path / "orders.jsonl")
    h.ex = h.make_executor(journal=j)
    h.broker.submit_script = ["hang"]
    h.broker.get_script = [RuntimeError("down")] * 10

    async def body(h):
        r = await h.ex.submit(h.order(cid="u1"))
        assert r.status is ExecStatus.UNKNOWN
        [oo] = j.open_orders()
        assert oo.order.client_order_id == "u1"
        fill = ScriptBroker.fill_for(oo.order, "99")
        await h.ex.resolve_late(oo.order, fill, "late fill found at broker")
        assert j.open_orders() == []
        assert h.gate.fills[-1] == fill

    run(h.run(body))
    t = [r["t"] for r in recs(tmp_path / "orders.jsonl")]
    assert t == ["intent", "fill", "done"]
    assert h.kill.is_tripped  # a late answer never resets the kill switch


def test_resolve_late_without_fill_releases_reservation(harness, tmp_path):
    h = harness()
    j = OrderJournal(tmp_path / "orders.jsonl")
    h.ex = h.make_executor(journal=j)
    o = h.order(cid="gone")
    j.intent(o, T0)

    async def body(h):
        await h.ex.resolve_late(o, None, "broker: not filled")

    run(h.run(body))
    assert h.gate.released == [o] and j.open_orders() == []
    assert recs(tmp_path / "orders.jsonl")[-1]["status"] == "FAILED"
