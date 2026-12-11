from __future__ import annotations

import asyncio

from fluyt.monitoring import Alert, AlertManager, Severity, SinkError, TransientSinkError
from tests.monitoring.helpers import Clock, RecSink, fast_cfg, flush

C, W, I = Severity.CRITICAL, Severity.WARNING, Severity.INFO


def run(coro):
    return asyncio.run(coro)


def test_condition_fires_once_renotifies_and_resolves():
    async def body():
        clock, s = Clock(), RecSink()
        m = AlertManager(fast_cfg(renotify_s=60), [s], clock=clock)
        m.start()
        for _ in range(5):
            m.set_condition("k", True, Alert("", C, "bad"))
            m.tick()
        clock.t += 61
        m.tick()  # renotify
        m.tick()  # not again yet
        m.set_condition("k", False, Alert("", I, ""), "fixed")
        m.set_condition("k", False, Alert("", I, ""), "fixed")  # resolve only once
        await flush(m)
        await m.close()
        assert s.titles() == ["bad", "bad (still active, 1 min)", "RESOLVED: bad"]
        assert s.got[-1].resolved and not m.is_active("k")
    run(body())


def test_resolution_goes_only_to_sinks_that_saw_the_alert():
    async def body():
        log, tg = RecSink("log"), RecSink("tg", min_severity=W)
        m = AlertManager(fast_cfg(), [log, tg])
        m.start()
        m.set_condition("warn", True, Alert("", W, "w"))
        m.set_condition("info", True, Alert("", I, "i"))
        m.set_condition("warn", False, Alert("", I, ""))
        m.set_condition("info", False, Alert("", I, ""))
        await flush(m)
        await m.close()
        assert tg.titles() == ["w", "RESOLVED: w"]
        assert len(log.got) == 4
    run(body())


def test_notify_cooldown():
    async def body():
        clock, s = Clock(), RecSink()
        m = AlertManager(fast_cfg(), [s], clock=clock)
        m.start()
        m.notify(Alert("x", W, "a"), cooldown_s=10)
        m.notify(Alert("x", W, "a"), cooldown_s=10)
        clock.t += 11
        m.notify(Alert("x", W, "a"), cooldown_s=10)
        m.notify(Alert("y", W, "b"))
        m.notify(Alert("y", W, "b"))
        await flush(m)
        await m.close()
        assert s.keys() == ["x", "x", "y", "y"]
    run(body())


def test_transient_and_timeout_retried_permanent_not():
    async def body():
        flaky = RecSink("flaky", script=[TransientSinkError("503"), "hang"])
        perm = RecSink("perm", script=[SinkError("401")])
        m = AlertManager(fast_cfg(), [flaky, perm])
        m.start()
        m.notify(Alert("a", C, "x"))
        await asyncio.sleep(0.3)
        await m.close()
        assert flaky.attempts == 3 and flaky.titles() == ["x"]
        assert perm.attempts == 1 and perm.got == [] and m.failed == 1
    run(body())


def test_gives_up_after_retries():
    async def body():
        s = RecSink(script=[TransientSinkError("x")] * 10)
        m = AlertManager(fast_cfg(sink_retries=2), [s])
        m.start()
        m.notify(Alert("a", C, "x"))
        m.notify(Alert("b", C, "y"))  # next alert still goes out after the first is abandoned
        await asyncio.sleep(0.2)
        await m.close()
        assert m.failed >= 1
    run(body())


def test_dead_sink_does_not_block_other_sinks():
    async def body():
        dead = RecSink("dead", script=["hang"] * 100)
        log = RecSink("log")
        m = AlertManager(fast_cfg(sink_timeout_s=5), [dead, log])
        m.start()
        for i in range(3):
            m.notify(Alert(f"k{i}", C, str(i)))
        await asyncio.sleep(0.05)
        assert log.titles() == ["0", "1", "2"]
        await m.close(timeout=0.05)
    run(body())


def test_min_severity_filter_and_full_queue_never_raises():
    async def body():
        tg = RecSink("tg", min_severity=C)
        m = AlertManager(fast_cfg(sink_queue_maxsize=2), [tg])
        m.notify(Alert("i", I, "info"))  # filtered, not queued
        for i in range(5):  # not started: queue fills, extra are dropped and counted
            m.notify(Alert(f"c{i}", C, "c"))
        assert m.dropped == 3
        m.start()
        await flush(m)
        await m.close()
        assert tg.keys() == ["c0", "c1"]
    run(body())


def test_bad_alert_factory_is_contained():
    def boom() -> Alert:
        raise RuntimeError("x")

    m = AlertManager(fast_cfg(), [RecSink()])
    m.set_condition("k", True, boom)  # no event loop, no raise
    assert m.dropped == 1
