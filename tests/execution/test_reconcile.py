"""Restart recovery: gate replay from the journal, resolving open orders, positions vs balances."""
from __future__ import annotations

import asyncio
from decimal import Decimal as D
from typing import Any

from fluyt.execution import ExecutorConfig, LogSink, OrderExecutor
from fluyt.execution.broker import BrokerOrderNotFound
from fluyt.execution.journal import OrderJournal
from fluyt.execution.reconcile import Reconciler, restore_gate
from fluyt.models import AssetClass, Position, Side
from fluyt.risk import KillSwitch, RiskGate
from tests.execution.conftest import Clock, Prices, ScriptBroker
from tests.risk.test_gate import cfg, fill_for, order


def run(coro):
    return asyncio.run(coro)


class BalanceBroker(ScriptBroker):
    def __init__(self, balances: dict[str, str] | None = None) -> None:
        super().__init__()
        self.balances = {k: D(v) for k, v in (balances or {}).items()}
        self.balance_calls = 0
        self.on_balances: Any = None

    def balance_asset(self, symbol: str) -> str | None:
        return {"BTC": "BTC", "XAU": "XAU"}.get(symbol)

    async def get_balances(self) -> dict[str, D]:
        self.balance_calls += 1
        if self.on_balances:
            self.on_balances()
        return self.balances


class Env:
    def __init__(self, tmp, broker: ScriptBroker | None = None, **xcfg: Any) -> None:
        self.clock = Clock()
        self.kill = KillSwitch()
        self.gate = RiskGate(cfg(), self.kill)
        self.journal = OrderJournal(tmp / "orders.jsonl")
        self.broker = broker or BalanceBroker()
        self.cfg = ExecutorConfig(**{**dict(broker_timeout_s=0.05, broker_retries=1,
                                            backoff_base_s=0.001, backoff_max_s=0.001,
                                            restart_settle_s=0.0, log_path=str(tmp / "exec.jsonl")),
                                     **xcfg})
        self.sink = LogSink(self.cfg.log_path)
        self.ex = OrderExecutor(self.cfg, self.gate, self.broker, Prices(self.clock), self.kill,
                                self.sink, journal=self.journal, clock=self.clock)
        self.rec = Reconciler(self.cfg, self.ex, self.broker, self.gate, self.journal, self.kill,
                              self.sink, clock=self.clock)


# ---- replay -----------------------------------------------------------------------------------
def test_restore_gate_rebuilds_positions_and_day_pnl(tmp_path):
    e = Env(tmp_path)
    j = e.journal
    j.day("2026-12-11", 1.0, D(0))
    b1 = order("BTC", qty="0.02")
    j.fill(fill_for(b1, "50000", fee="1"), True)
    j.day("2026-12-12", 2.0, D(0))  # new day: realized resets
    s1 = order("BTC", Side.SELL, qty="0.01")
    j.fill(fill_for(s1, "49000"), True)
    st = j.load()

    g = RiskGate(cfg(), KillSwitch())
    restore_gate(g, st)
    assert g.positions["BTC"].qty == D("0.01") and g.positions["BTC"].avg_price == D(50000)
    assert g.realized_today == D("-10") and g.day == "2026-12-12"

    # snapshot round trip gives the same state
    j.compact(st, g.export_state())
    g2 = RiskGate(cfg(), KillSwitch())
    restore_gate(g2, OrderJournal(tmp_path / "orders.jsonl").load())
    assert g2.export_state() == g.export_state()


def test_restored_day_loss_keeps_the_halt(tmp_path):
    e = Env(tmp_path)
    e.journal.day("2026-12-12", 1.0, D(0))
    b = order("BTC", qty="0.05")
    e.journal.fill(fill_for(b, "50000"), True)
    e.journal.fill(fill_for(order("BTC", Side.SELL, qty="0.05"), "39000"), True)  # -550
    g = RiskGate(cfg(), KillSwitch())
    restore_gate(g, e.journal.load())
    assert g.daily_loss_hit  # a restart does not wipe the daily loss limit


# ---- open orders ------------------------------------------------------------------------------
def test_startup_applies_late_fill_and_releases_missing(tmp_path):
    e = Env(tmp_path)
    filled, missing = order("BTC", qty="0.01", oid="f1"), order("BTC", qty="0.01", oid="m1")
    e.journal.intent(filled, e.clock() - 60)
    e.journal.intent(missing, e.clock() - 60)
    e.broker.get_script = [lambda _: fill_for(filled, "50000"), BrokerOrderNotFound("m1")]

    async def go():
        e.sink.start()
        left = await e.rec.resolve_open(startup=True)
        await e.sink.close()
        return left

    assert run(go()) == 0
    assert e.gate.positions["BTC"].qty == D("0.01")
    assert e.journal.open_orders() == [] and not e.kill.is_tripped


def test_startup_unresolvable_order_trips_kill(tmp_path):
    e = Env(tmp_path)
    e.journal.intent(order("BTC", oid="q1"), e.clock() - 60)
    e.broker.get_script = [RuntimeError("down")]
    assert run(e.rec.resolve_open(startup=True)) == 1
    assert e.kill.is_tripped and "could not be reconciled" in e.kill.reason
    assert len(e.journal.open_orders()) == 1  # still open: retried in the background


def test_startup_waits_for_settle_before_trusting_not_found(tmp_path):
    e = Env(tmp_path, restart_settle_s=0.05)
    e.clock.t = __import__("time").time()
    e.rec._clock = __import__("time").time  # real time so the sleep advances it
    e.journal.intent(order("BTC", oid="new"), e.clock())
    e.broker.get_script = [BrokerOrderNotFound("new")]
    t0 = __import__("time").monotonic()
    run(e.rec.resolve_open(startup=True))
    assert __import__("time").monotonic() - t0 >= 0.04


def test_background_skips_young_and_current_orders(tmp_path):
    e = Env(tmp_path, restart_settle_s=30)
    e.journal.intent(order("BTC", oid="young"), e.clock())
    assert run(e.rec.resolve_open()) == 1 and e.broker.gets == 0
    e.cfg = e.rec._cfg = e.cfg.model_copy(update={"restart_settle_s": 0})
    e.ex.current_cid = "young"
    assert run(e.rec.resolve_open()) == 0 and e.broker.gets == 0


def test_background_failure_just_retries_later(tmp_path):
    e = Env(tmp_path)
    e.journal.intent(order("BTC", oid="b1"), e.clock() - 60)
    e.broker.get_script = [RuntimeError("x"), None]  # error, then "still working"
    assert run(e.rec.resolve_open()) == 1
    assert run(e.rec.resolve_open()) == 1
    assert not e.kill.is_tripped


# ---- positions vs balances --------------------------------------------------------------------
def _hold(e: Env, sym: str, qty: str) -> None:
    e.gate.positions[sym] = Position(sym, e.gate.cfg.symbols[sym].asset_class, D(qty), D(100))


def test_positions_match_within_fee_tolerance(tmp_path):
    e = Env(tmp_path, broker=BalanceBroker({"BTC": "0.0999"}))
    _hold(e, "BTC", "0.1")  # buy fee taken in BTC: account holds slightly less
    assert run(e.rec.check_positions()) is True and not e.kill.is_tripped


def test_broker_holding_less_trips_kill(tmp_path):
    e = Env(tmp_path, broker=BalanceBroker({"BTC": "0.05"}))
    _hold(e, "BTC", "0.1")
    assert run(e.rec.check_positions()) is False
    assert e.kill.is_tripped and "do not match" in e.kill.reason


def test_extra_holdings_at_broker_are_fine(tmp_path):
    e = Env(tmp_path, broker=BalanceBroker({"BTC": "5", "USDT": "1000"}))
    _hold(e, "BTC", "0.1")
    assert run(e.rec.check_positions()) is True


def test_short_on_spot_is_a_mismatch(tmp_path):
    e = Env(tmp_path, broker=BalanceBroker({"BTC": "1"}))
    _hold(e, "BTC", "-0.1")
    assert run(e.rec.check_positions()) is False


def test_position_check_skipped_when_order_runs_meanwhile(tmp_path):
    e = Env(tmp_path, broker=BalanceBroker({"BTC": "0"}))
    _hold(e, "BTC", "0.1")
    e.broker.on_balances = lambda: setattr(e.ex, "processed", e.ex.processed + 1)
    assert run(e.rec.check_positions()) is None and not e.kill.is_tripped
    e.ex.current_cid = "busy"
    assert run(e.rec.check_positions()) is None


def test_no_balance_capability_is_skipped(tmp_path):
    e = Env(tmp_path, broker=ScriptBroker())
    e.rec._broker = e.broker
    _hold(e, "BTC", "0.1")
    assert run(e.rec.check_positions()) is None


def test_tick_survives_errors(tmp_path):
    e = Env(tmp_path)
    events: list[str] = []
    e.rec._sink = type("S", (), {"emit": lambda self, ev, **k: events.append(ev)})()

    async def boom():
        raise RuntimeError("x")
    e.broker.get_balances = boom  # type: ignore[method-assign]
    run(e.rec.tick())
    assert events == ["reconciler_error"]


def test_rounding_dust_is_not_a_mismatch(tmp_path):
    e = Env(tmp_path, broker=BalanceBroker({"BTC": "0"}))
    e.gate.positions["BTC"] = Position("BTC", e.gate.cfg.symbols["BTC"].asset_class,
                                       D("0.00001"), D(50000))  # 0.50 worth left after a sell
    assert run(e.rec.check_positions()) is True
    e.gate.positions["BTC"].qty = D("0.001")  # 50 worth missing: real
    assert run(e.rec.check_positions()) is False


# ---- two-sided net positions (margin / CFD brokers, e.g. MT5) ---------------------------------
class NetBroker(ScriptBroker):
    def __init__(self, positions: dict[str, str], symbols: set[str] | None = None) -> None:
        super().__init__()
        self.held = {k: D(v) for k, v in positions.items()}
        self.symbols = symbols if symbols is not None else set(self.held)

    def position_symbols(self) -> set[str]:
        return set(self.symbols)

    async def get_positions(self) -> dict[str, D]:
        return dict(self.held)


def test_net_positions_short_matches(tmp_path):
    e = Env(tmp_path, broker=NetBroker({"EURUSD": "-10000", "XAU": "2"}))
    _hold(e, "EURUSD", "-10000")
    _hold(e, "XAU", "2")
    assert run(e.rec.check_positions()) is True and not e.kill.is_tripped


def test_net_positions_short_mismatch_trips(tmp_path):
    e = Env(tmp_path, broker=NetBroker({"EURUSD": "-5000"}))
    _hold(e, "EURUSD", "-10000")
    assert run(e.rec.check_positions()) is False
    assert e.kill.is_tripped and "broker positions" in e.kill.reason


def test_net_positions_broker_has_more_trips(tmp_path):
    """Unlike spot balances, extra exposure at a margin broker is a real, unmanaged position."""
    e = Env(tmp_path, broker=NetBroker({"EURUSD": "3000"}))
    assert run(e.rec.check_positions()) is False and e.kill.is_tripped


def test_net_positions_ignore_other_brokers_symbols_and_dust(tmp_path):
    e = Env(tmp_path, broker=NetBroker({"EURUSD": "1000.01"}, symbols={"EURUSD"}))
    _hold(e, "BTC", "0.1")  # not this broker's
    _hold(e, "EURUSD", "1000")  # 0.01 off at mark 100 = 1 <= dust 2
    assert run(e.rec.check_positions()) is True and not e.kill.is_tripped


def test_net_positions_skipped_while_order_runs(tmp_path):
    e = Env(tmp_path, broker=NetBroker({"EURUSD": "0"}))
    _hold(e, "EURUSD", "1000")
    e.ex.current_cid = "busy"
    assert run(e.rec.check_positions()) is None and not e.kill.is_tripped


# ---- margin snapshots (leveraged brokers, e.g. Binance USD-M) ---------------------------------
class MarginBroker(NetBroker):
    def __init__(self, equity: str, liq: dict[str, str]) -> None:
        super().__init__({}, symbols=set())
        self.equity, self.liq, self.calls = D(equity), {k: D(v) for k, v in liq.items()}, 0

    async def get_margin_state(self):
        from fluyt.execution.broker import MarginState
        self.calls += 1
        return MarginState(self.equity, 1_000_000.0, dict(self.liq))


def _margin_env(tmp_path, broker: MarginBroker) -> Env:
    from tests.risk.test_margin import mcfg
    e = Env(tmp_path, broker=broker)
    e.gate = e.rec._gate = RiskGate(mcfg(), e.kill)
    return e


def test_check_margin_feeds_gate_and_warns_near_liquidation(tmp_path):
    from tests.risk.test_margin import po
    e = _margin_env(tmp_path, MarginBroker("10000", {"BTCP": "85000"}))
    e.gate.update_margin(D(10_000), {}, 1_000_000.0)
    o = po("BTCP", Side.BUY, "0.05")
    assert e.gate.check(o, D(100_000), 1_000_000.0)
    e.gate.on_fill(fill_for(o, "100000"))
    assert run(e.rec.check_margin()) is False
    assert e.gate.liquidation_distance_pct("BTCP") == D(15)
    assert not e.kill.is_tripped  # warns and blocks adding; never trades or kills by itself
    assert e.gate.check(po("BTCP", Side.BUY, "0.001"), D(100_000), 1_000_000.0).code == "liquidation_distance"


def test_check_margin_flags_high_leverage_and_skips_without_capability(tmp_path):
    e = _margin_env(tmp_path, MarginBroker("1000", {}))
    e.gate.positions["BTCP"] = Position("BTCP", AssetClass.CRYPTO, D("0.02"), D(100_000))
    assert run(e.rec.check_margin()) is False and e.gate.account_leverage() == D(2)
    assert run(Env(tmp_path).rec.check_margin()) is None  # spot broker: no margin data


def test_tick_refreshes_margin_on_its_own_interval(tmp_path):
    b = MarginBroker("10000", {})
    e = _margin_env(tmp_path, b)
    e.rec._cfg = e.cfg.model_copy(update={"margin_check_s": 30.0})
    run(e.rec.tick())
    run(e.rec.tick())
    assert b.calls == 1
    e.clock.t += 31
    run(e.rec.tick())
    assert b.calls == 2 and e.gate.margin_equity == D(10_000)
