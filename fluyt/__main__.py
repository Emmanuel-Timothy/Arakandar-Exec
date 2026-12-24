"""Fluyt entry point.

  python -m fluyt check [--broker sim|binance|oanda|mt5]   validate config + env, no network
  python -m fluyt run   [--broker sim|binance|oanda|mt5] [--no-strategies] [--test-order BTCUSD:buy:0.0002 [--round-trip]]
  python -m fluyt kill  [reason]                     halt all trading (touches the kill file)
  python -m fluyt reduce-only [reason] | --off       exits only / back to normal (reduce-only file)
  python -m fluyt advise [--offline] [--send] [--loop]  SBN + reksa dana picks (recommend only, no orders)

Paper is the default. --broker binance uses the Binance TESTNET and --broker oanda the OANDA
PRACTICE account (--broker mt5 a MetaTrader 5 DEMO account) unless the config is live, and a live config additionally needs --confirm-live. Ctrl-C / SIGTERM shut down gracefully.
`run` starts every `strategies:` entry with enabled: true (orders go through the one executor and
the risk gate); --no-strategies starts none.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import sys
import time
from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation

from fluyt.config import AppConfig, load_config
from fluyt.execution import ExecStatus
from fluyt.manual import (
    DEFAULT_MAX_NOTIONAL, DEFAULT_SLIPPAGE_PCT, ManualOrderError, ManualOrderSpec, place_test_order,
)
from fluyt.runtime import BrokerKind, Runtime, StartupError, missing_env, preflight
from fluyt.strategy.live import StrategySet

log = logging.getLogger("fluyt")
EXIT_OK, EXIT_ERROR, EXIT_REFUSED, EXIT_TEST_FAILED = 0, 1, 2, 3


def _setup_logging(level: str) -> None:
    logging.basicConfig(level=level.upper(), stream=sys.stderr,
                        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s")
    # httpx logs full request URLs (signed query strings) at INFO: keep them out of the logs.
    for noisy in ("httpx", "httpcore", "websockets"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def _decimal(s: str) -> Decimal:
    try:
        return Decimal(s)
    except InvalidOperation:
        raise argparse.ArgumentTypeError(f"not a number: {s!r}") from None


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m fluyt", description="Fluyt trading runtime")
    p.add_argument("--config", help="config file (default: $FLUYT_CONFIG or config/fluyt.yaml)")
    p.add_argument("--log-level", default=os.environ.get("FLUYT_LOG_LEVEL", "INFO"))
    sub = p.add_subparsers(dest="cmd", required=True)

    def broker_args(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--broker", type=BrokerKind, choices=list(BrokerKind), default=BrokerKind.SIM,
                        help="sim: simulated fills (default). binance: Binance testnet. oanda: OANDA "
                             "practice account. mt5: MetaTrader 5 demo account (Windows). Real money only with a live config + --confirm-live")
        sp.add_argument("--confirm-live", action="store_true",
                        help="required, on top of the config flags, to start with a LIVE config")

    def replay_args(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--replay", metavar="CSV",
                        help="replay prices from this CSV instead of connecting to any venue "
                             "(paper + --broker sim only; see fluyt.feeds.replay)")
        sp.add_argument("--replay-step", type=float, default=None,
                        help="seconds between time steps of the replay file (default 1)")
        sp.add_argument("--replay-end", choices=["loop", "hold", "stop"], default=None,
                        help="at the end of the file: loop, hold the last prices (default) or stop")

    c = sub.add_parser("check", help="validate config and env vars; no network")
    broker_args(c)
    replay_args(c)

    r = sub.add_parser("run", help="start feeds, risk gate, monitoring, broker and executor")
    broker_args(r)
    replay_args(r)
    r.add_argument("--reduce-only", action="store_true",
                   help="start in reduce-only mode: only orders that shrink a position pass")
    r.add_argument("--no-strategies", action="store_true",
                   help="do not start the enabled strategies from the config")
    r.add_argument("--test-order", metavar="SYMBOL:SIDE:QTY",
                   help="MANUAL TEST: once the price is fresh, submit one tiny LIMIT IOC order "
                        "through the executor (paper/testnet only), e.g. BTCUSD:buy:0.0002")
    r.add_argument("--round-trip", action="store_true",
                   help="after the test order fills, submit the opposite side to close it")
    r.add_argument("--max-notional", type=_decimal, default=DEFAULT_MAX_NOTIONAL,
                   help=f"test order notional cap in base currency (default {DEFAULT_MAX_NOTIONAL})")
    r.add_argument("--slippage-pct", type=_decimal, default=DEFAULT_SLIPPAGE_PCT,
                   help=f"test order limit vs mark, percent (default {DEFAULT_SLIPPAGE_PCT}, max 2)")
    r.add_argument("--price-timeout", type=float, default=30.0,
                   help="seconds to wait for a fresh price before the test order (default 30)")
    r.add_argument("--exit-after-test", action="store_true",
                   help="shut down after the test order instead of running until Ctrl-C")

    k = sub.add_parser("kill", help="halt all trading now: creates risk.kill_switch_file")
    k.add_argument("reason", nargs="*", help="written into the kill file")

    ro = sub.add_parser("reduce-only", help="exits only: creates risk.reduce_only_file (--off removes it)")
    ro.add_argument("reason", nargs="*", help="written into the file")
    ro.add_argument("--off", action="store_true", help="lift reduce-only (deletes the file)")
    n = sub.add_parser("news", help="refresh the news calendar once and list upcoming blackouts")
    n.add_argument("--days", type=float, default=7.0, help="how far ahead to list (default 7)")
    n.add_argument("--offline", action="store_true", help="cache and news.files only, no fetch")
    a = sub.add_parser("advise", help="rank Indonesian SBN and reksa dana and print (or send) the top "
                                      "picks; recommendation only, never places orders")
    a.add_argument("--offline", action="store_true", help="cache and advisor files only, no fetch")
    a.add_argument("--send", action="store_true", help="also send the picks to Telegram "
                                                       "(FLUYT_TELEGRAM_BOT_TOKEN / FLUYT_TELEGRAM_CHAT_ID)")
    a.add_argument("--loop", action="store_true", help="repeat every advisor.interval_s (default weekly)")
    return p


# ---- commands ----------------------------------------------------------------------------
def with_replay(app: AppConfig, args: argparse.Namespace) -> AppConfig:
    """Apply --replay/--replay-step/--replay-end on top of the config's feeds.replay."""
    from fluyt.feeds.config import ReplayConfig
    path, step, end = (getattr(args, k, None) for k in ("replay", "replay_step", "replay_end"))
    cur = app.feeds.replay
    if path is None and cur is None:
        if step is not None or end is not None:
            raise StartupError("--replay-step/--replay-end need --replay (or feeds.replay)")
        return app
    raw = cur.model_dump() if cur is not None else {}
    raw.update({k: v for k, v in (("path", path), ("step_s", step), ("on_end", end)) if v is not None})
    rp = ReplayConfig.model_validate(raw)
    return app.model_copy(update={"feeds": app.feeds.model_copy(update={"replay": rp})})


def cmd_kill(app: AppConfig, reason: str) -> int:
    f = app.risk.kill_switch_file
    if f is None:
        print("risk.kill_switch_file is not set in the config; cannot signal a running Fluyt.",
              file=sys.stderr)
        return EXIT_REFUSED
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_text(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {reason or 'manual kill'}\n")
    print(f"KILL SWITCH SET: {f}\nRunning Fluyt halts within executor.kill_poll_s "
          f"({app.executor.kill_poll_s}s). Delete the file and restart to resume.")
    return EXIT_OK


def cmd_reduce_only(app: AppConfig, reason: str, off: bool) -> int:
    f = app.risk.reduce_only_file
    if f is None:
        print("risk.reduce_only_file is not set in the config; cannot signal a running Fluyt.",
              file=sys.stderr)
        return EXIT_REFUSED
    if off:
        f.unlink(missing_ok=True)
        extra = " (config reduce_only: true still applies)" if app.risk.reduce_only else ""
        print(f"REDUCE-ONLY OFF: removed {f}. New entries allowed on the next order{extra}.")
        return EXIT_OK
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_text(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {reason or 'manual reduce-only'}\n")
    print(f"REDUCE-ONLY ON: {f}\nRunning Fluyt now accepts only orders that shrink a position. "
          "Open positions are kept. Undo: python -m fluyt reduce-only --off")
    return EXIT_OK


def cmd_check(app: AppConfig, broker: BrokerKind, confirm_live: bool,
              env: Mapping[str, str]) -> int:
    preflight(app, broker, confirm_live=confirm_live)
    missing = missing_env(app, broker, env)
    if "telegram" in app.monitoring.sinks:
        missing += [n for n in ("FLUYT_TELEGRAM_BOT_TOKEN", "FLUYT_TELEGRAM_CHAT_ID") if not env.get(n)]
    net = {BrokerKind.BINANCE: " (testnet)", BrokerKind.BINANCE_FUTURES: " (futures testnet)", BrokerKind.OANDA: " (practice)", BrokerKind.MT5: " (demo)"}
    print(f"mode: {'LIVE' if app.is_live else 'PAPER'}   broker: {broker.value}"
          f"{'' if app.is_live else net.get(broker, '')}")
    print(f"instruments: {', '.join(sorted(app.instruments)) or '(none)'}")
    print(f"kill switch file: {app.risk.kill_switch_file}")
    print(f"reduce-only file: {app.risk.reduce_only_file}"
          f"{'   (reduce_only: true in config)' if app.risk.reduce_only else ''}")
    print(f"executor log: {app.executor.log_path}")
    if app.feeds.replay is not None:
        print(f"prices: REPLAYED from {app.feeds.replay.path} (no venue connection)")
    if missing:
        print("missing env vars: " + ", ".join(missing), file=sys.stderr)
        return EXIT_REFUSED
    print("OK")
    return EXIT_OK


async def run(app: AppConfig, args: argparse.Namespace, env: Mapping[str, str] | None = None,
              runtime: Runtime | None = None) -> int:
    spec = ManualOrderSpec.parse(args.test_order) if args.test_order else None
    if spec is not None and app.is_live:
        raise ManualOrderError("manual test orders are disabled in live mode")
    rt = runtime or Runtime(app, args.broker, env=env, confirm_live=args.confirm_live)
    log.warning("Fluyt starting: mode=%s broker=%s venue=%s", rt.mode, args.broker.value, rt.venue)
    strategies: StrategySet | None = None
    if not getattr(args, "no_strategies", False) and any(s.enabled for s in app.strategies.values()):
        try:  # validates specs/params before anything connects
            strategies = StrategySet(app, rt.executor, rt.feeds.book, rt.gate, rt.sink, rt.feeds.fx.rate,
                                     mt5=rt.feeds.mt5_session)
        except ValueError as e:
            raise StartupError(f"strategies: {e}") from None
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, stop.set)
    code = EXIT_OK
    try:
        await rt.start()
        log.warning("Fluyt running. Kill switch: python -m fluyt kill  (or touch %s). Ctrl-C to stop.",
                    app.risk.kill_switch_file)
        waits: set[asyncio.Future[object]] = {asyncio.ensure_future(stop.wait())}
        assert rt.executor_task is not None
        waits.add(rt.executor_task)  # type: ignore[arg-type]
        test: asyncio.Task[int] | None = None
        if spec is not None:
            test = asyncio.create_task(_test_order(rt, spec, args), name="fluyt-test-order")
            waits.add(test)  # type: ignore[arg-type]
        if strategies is not None:  # each runner submits only via rt.executor (risk gate first)
            waits.update(await strategies.start())  # type: ignore[arg-type]
        while True:
            done, _ = await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
            if stop.is_set():
                break
            if rt.executor_task in done:
                exc = rt.executor_task.exception()
                log.critical("executor stopped unexpectedly: %r", exc)
                rt.kill.trip(f"executor task ended: {exc!r}")
                code = EXIT_ERROR
                break
            for t in [t for t in done if strategies is not None and strategies.by_task(t)]:
                waits.discard(t)
                strategies.stopped(t)  # type: ignore[union-attr]  # alerts; others keep running
            if test is not None and test in done:
                waits.discard(test)  # type: ignore[arg-type]
                code = test.result()
                if args.exit_after_test:
                    break
                test = None
        for w in waits:
            if w is not rt.executor_task:
                w.cancel()
    finally:
        if strategies is not None:
            await strategies.close()  # no new orders before the executor stops
        await rt.shutdown("signal" if stop.is_set() else "exit")
    if rt.kill.is_tripped:
        log.critical("kill switch is TRIPPED: %s", rt.kill.reason)
    return code


async def _test_order(rt: Runtime, spec: ManualOrderSpec, args: argparse.Namespace) -> int:
    log.warning("MANUAL TEST ORDER: waiting up to %.0fs for a fresh %s price",
                args.price_timeout, spec.symbol)
    if not await rt.wait_for_price(spec.symbol, args.price_timeout):
        log.error("MANUAL TEST ORDER not sent: no fresh %s price (check feed / FX rate)", spec.symbol)
        return EXIT_TEST_FAILED
    try:
        reports = await place_test_order(rt.app, rt.executor, rt.feeds.book, spec,
                                         round_trip=args.round_trip,
                                         max_notional=args.max_notional,
                                         slippage_pct=args.slippage_pct)
    except ManualOrderError as e:
        log.error("MANUAL TEST ORDER refused: %s", e)
        return EXIT_TEST_FAILED
    for r in reports:
        o, f = r.order, r.fill
        fill = f" filled {f.qty} @ {f.price} fee {f.fee}" if f else ""
        log.warning("MANUAL TEST ORDER %s %s %s %s limit=%s -> %s %s%s", o.client_order_id,
                    o.side.value, o.qty, o.symbol, o.limit_price, r.status.value, r.reason, fill)
    log.warning("position after test: %s", rt.gate.positions.get(spec.symbol))
    return EXIT_OK if all(r.status is ExecStatus.FILLED for r in reports) else EXIT_TEST_FAILED


def cmd_news(app: AppConfig, days: float, offline: bool) -> int:
    """Works with news.enabled false too, so the calendar can be checked before turning it on."""
    from datetime import datetime, timezone
    from fluyt.news import NewsFeed, build_calendar
    syms = {s: v.asset_class for s, v in app.risk.symbols.items()}
    cal = build_calendar(app.news, app.instruments, syms)
    feed = NewsFeed(app.news, cal)
    feed.load_startup()
    if not offline and app.news.sources and not asyncio.run(feed.refresh()):
        print(f"refresh FAILED: {cal.last_error} (showing cached events)", file=sys.stderr)
    now = time.time()
    print(f"news blackouts {'ON' if app.news.enabled else 'OFF (news.enabled: false)'}; "
          f"min impact {app.news.min_impact}; {len(cal.events)} event(s) loaded")
    if st := cal.stale_reason(now):
        print(f"WARNING: {st}")
    for e in cal.upcoming(now - 3600, days * 86400):
        b, a = cal.window(e)
        hit = cal.symbols_for(e)
        t = datetime.fromtimestamp(e.ts, timezone.utc).astimezone().strftime("%a %d %b %H:%M %Z")
        print(f"{t}  {e.currency:<6} {e.title:<40} -{b / 60:.0f}m/+{a / 60:.0f}m  "
              f"{', '.join(hit) if hit else '(no configured symbol)'}")
    return EXIT_OK


def cmd_advise(app: AppConfig, offline: bool, send: bool, loop: bool) -> int:
    """Separate from `run`: nothing here can reach the executor, the risk gate or a broker."""
    from fluyt.advisor.runner import run_once

    async def go() -> int:
        while True:
            try:
                res = await run_once(app.advisor, offline=offline, send=send)
                print(res.text, flush=True)
                if send and app.advisor.telegram and not res.sent:
                    print("telegram send FAILED (see log)", file=sys.stderr)
                    if not loop:
                        return EXIT_ERROR
            except Exception as e:  # noqa: BLE001 - a bad run must not kill the weekly loop
                log.error("advisor run failed: %r", e)
                if not loop:
                    return EXIT_ERROR
            if not loop:
                return EXIT_OK
            await asyncio.sleep(app.advisor.interval_s)
    return asyncio.run(go())


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    _setup_logging(args.log_level)
    try:
        app = load_config(args.config)
    except Exception as e:  # noqa: BLE001 - config errors: message only, refuse to start
        print(f"config error: {e}", file=sys.stderr)
        return EXIT_REFUSED
    try:
        if args.cmd == "kill":
            return cmd_kill(app, " ".join(args.reason))
        if args.cmd == "reduce-only":
            return cmd_reduce_only(app, " ".join(args.reason), args.off)
        if args.cmd == "news":
            return cmd_news(app, args.days, args.offline)
        if args.cmd == "advise":
            return cmd_advise(app, args.offline, args.send, args.loop)
        app = with_replay(app, args)
        if args.cmd == "check":
            return cmd_check(app, args.broker, args.confirm_live, os.environ)
        if getattr(args, "reduce_only", False):
            app = app.model_copy(update={"risk": app.risk.model_copy(update={"reduce_only": True})})
        return asyncio.run(run(app, args))
    except (StartupError, ManualOrderError) as e:
        print(f"refused: {e}", file=sys.stderr)
        return EXIT_REFUSED
    except KeyboardInterrupt:
        return EXIT_OK
    except Exception as e:  # noqa: BLE001 - e.g. broker startup failed; shutdown already ran
        log.critical("Fluyt stopped on error: %r", e)
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
