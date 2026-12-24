"""Live wiring for the `strategies:` config: one StrategyHost + OrderFactory + StrategyRunner per
enabled entry. ORDER PATH: runners only call executor.submit() (the ONE executor, risk gate
first). Warm-up fetches public klines (or MT5 terminal history) and calls Strategy.warm_up, which cannot place orders."""
from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Protocol

import httpx

from fluyt.backtest.data import interval_s
from fluyt.backtest.download import BinanceKlineClient
from fluyt.strategy.base import Bar
from fluyt.strategy.host import StrategyHost
from fluyt.strategy.orders import OrderFactory
from fluyt.strategy.runner import PositionSource, StrategyRunner, Submitter, TickSource

if TYPE_CHECKING:
    from fluyt.config import AppConfig
    from fluyt.mt5 import Mt5Session
    from fluyt.strategy.config import StrategyConfig

log = logging.getLogger("fluyt.strategy")
FxRate = Callable[[str], Decimal | None]  # quote ccy -> base-currency rate, None if untrusted


class Emitter(Protocol):  # executor/monitor event sink (LogSink / AlertingLogSink)
    def emit(self, event: str, **data: Any) -> None: ...


def check_warmup_venue(app: AppConfig, name: str, cfg: StrategyConfig) -> None:
    """Warm-up history must come from the same network as live prices: testnet prices differ from
    mainnet, and mixing them fakes a crossover on the first live bar."""
    if cfg.warmup_bars == 0:
        return
    ins = [app.instruments.get(s) for s in cfg.factory()().symbols]
    if ins and all(i is not None and i.venue == "mt5" for i in ins):
        return  # history comes from the same terminal (and account) as the live prices
    if not cfg.warmup_url:
        raise ValueError(f"strategies.{name}: warmup_bars > 0 needs warmup_url")
    feed_testnet = "testnet" in app.feeds.binance.ws_url
    if feed_testnet != ("testnet" in cfg.warmup_url):
        raise ValueError(f"strategies.{name}: warmup_url {cfg.warmup_url} and feeds.binance.ws_url "
                         f"{app.feeds.binance.ws_url} are different networks (testnet vs mainnet)")


async def fetch_warmup(app: AppConfig, cfg: StrategyConfig, symbols: tuple[str, ...], fx: FxRate,
                       now: float, client: BinanceKlineClient, fx_wait_s: float = 30.0,
                       sleep: Callable[[float], Any] = asyncio.sleep) -> list[Bar]:
    """The last cfg.warmup_bars COMPLETED bars per symbol, prices in base currency (at the current
    FX rate: fine for USDT~USD, documented approximation), merged oldest first."""
    interval = cfg.warmup_interval or cfg.interval
    step = interval_s(interval)
    end_ms = int(math.floor(now / step) * step * 1000)  # start of the bar still forming
    start_ms = end_ms - cfg.warmup_bars * step * 1000
    out: list[Bar] = []
    for sym in symbols:
        ins = app.instruments[sym]
        if ins.venue != "binance":
            raise ValueError(f"{sym}: warm-up supports binance only, got {ins.venue}")
        rate = fx(ins.quote_ccy)
        waited = 0.0
        while rate is None and waited < fx_wait_s:  # live reference rate needs the feed first
            await sleep(0.5)
            waited += 0.5
            rate = fx(ins.quote_ccy)
        if rate is None:
            raise ValueError(f"no trusted {ins.quote_ccy}->{app.base_currency} rate for warm-up")
        for k in await client.fetch(ins.venue_symbol, interval, start_ms, end_ms):
            s = k.open_ms / 1000
            out.append(Bar(sym, s, s + step, k.open * rate, k.high * rate, k.low * rate,
                           k.close * rate, k.volume))
    out.sort(key=lambda b: (b.end_ts, b.symbol))
    return out


MT5_TIMEFRAMES = {"1h": 16385, "1d": 16408}  # ENUM_TIMEFRAMES
MT5_SERVER_UTC_OFFSET_S = 2 * 3600  # most FX servers: UTC+2 in winter, +3 in summer (day ends at the New York close)


async def fetch_warmup_mt5(app: AppConfig, cfg: StrategyConfig, symbols: tuple[str, ...], now: float,
                           session: Mt5Session) -> list[Bar]:
    """The last completed bars per symbol from the MetaTrader 5 terminal (read-only), oldest first, weekend bars dropped.
    Server times are turned into UTC with a fixed 2 h offset, so summer bars end 1 h late: harmless for daily closes, and a
    bar can never look finished early. Only symbols quoted in the account currency: converting years of another currency's
    history at today's rate would distort it."""
    interval = cfg.warmup_interval or cfg.interval
    tf, step = MT5_TIMEFRAMES.get(interval), interval_s(interval)
    if tf is None:
        raise ValueError(f"MT5 warm-up supports {sorted(MT5_TIMEFRAMES)}, got {interval}")
    foreign = [s for s in symbols if app.instruments[s].quote_ccy != app.base_currency]
    if foreign:
        raise ValueError(f"MT5 warm-up needs symbols quoted in {app.base_currency}, not {foreign}")
    out: list[Bar] = []
    for sym in symbols:
        name = app.instruments[sym].venue_symbol

        def copy(mod: Any, name: str = name) -> list[tuple[float, ...]]:
            rates = mod.copy_rates_from_pos(name, tf, 0, cfg.warmup_bars + 1)
            if rates is None:
                raise ValueError(f"no {interval} history for {name}")
            return [(float(r["time"]), *(float(r[k]) for k in ("open", "high", "low", "close"))) for r in rates]

        for t, *ohlc in await session.run(copy, cfg.warmup_timeout_s):
            start = t - MT5_SERVER_UTC_OFFSET_S
            weekend = (int(t // 86400) + 3) % 7 >= 5  # server date; epoch day 0 = Thursday
            if weekend or start + step > now or min(ohlc) <= 0:
                continue
            o, h, lo, c = (Decimal(repr(x)) for x in ohlc)
            out.append(Bar(sym, start, start + step, o, h, lo, c))
    out.sort(key=lambda b: (b.end_ts, b.symbol))
    return out


@dataclass
class LiveStrategy:
    name: str
    cfg: StrategyConfig
    host: StrategyHost
    runner: StrategyRunner | None = None
    task: asyncio.Task[None] | None = None


class StrategySet:
    """Build (sync: validates specs/params, no I/O) -> await start() -> tasks -> await close()."""

    def __init__(self, app: AppConfig, executor: Submitter, ticks: TickSource,
                 positions: PositionSource, sink: Emitter, fx: FxRate, *,
                 kline_client: BinanceKlineClient | None = None, mt5: Mt5Session | None = None,
                 clock: Callable[[], float] = time.time) -> None:
        self.app, self._executor, self._ticks, self._positions = app, executor, ticks, positions
        self._sink, self._fx, self._clock = sink, fx, clock
        self._kc, self._mt5 = kline_client, mt5
        self._http: httpx.AsyncClient | None = None
        self.items: list[LiveStrategy] = []
        for name, cfg in app.strategies.items():
            if not cfg.enabled:
                continue
            check_warmup_venue(app, name, cfg)
            self.items.append(LiveStrategy(name, cfg, StrategyHost(cfg.factory(), cfg.host_mode,
                                                                   cfg.host_timeout_s)))

    @property
    def tasks(self) -> list[asyncio.Task[None]]:
        return [s.task for s in self.items if s.task is not None]

    def by_task(self, task: asyncio.Future[Any]) -> LiveStrategy | None:
        return next((s for s in self.items if s.task is task), None)

    async def start(self) -> list[asyncio.Task[None]]:
        for s in self.items:
            await s.host.start()
            await self._warm_up(s)
            factory = OrderFactory(self.app, s.host.strategy_id)  # fresh random run_id per start
            s.runner = StrategyRunner(s.host, factory, self._executor, self._ticks, self._positions,
                                      s.cfg.interval_s, max_consecutive_errors=s.cfg.max_consecutive_errors,
                                      clock=self._clock)
            s.task = asyncio.create_task(s.runner.run(), name=f"fluyt-strategy-{s.name}")
            log.warning("strategy %s started: id=%s run_id=%s symbols=%s interval=%s", s.name,
                        s.host.strategy_id, factory.run_id, ",".join(s.host.symbols), s.cfg.interval)
            self._sink.emit("strategy_started", name=s.name, strategy_id=s.host.strategy_id,
                            run_id=factory.run_id, interval=s.cfg.interval)
        return self.tasks

    async def _warm_up(self, s: LiveStrategy) -> None:
        """Best effort: on failure the strategy simply warms up on live bars (it trades later,
        never wrongly). Alerted so it is visible."""
        if s.cfg.warmup_bars == 0:
            return
        if self.app.feeds.replay is not None:  # history from the network would not match the file
            log.warning("strategy %s: replayed prices, skipping network warm-up", s.name)
            return
        try:
            if self._mt5 is not None and all(self.app.instruments[x].venue == "mt5" for x in s.host.symbols):
                bars = await fetch_warmup_mt5(self.app, s.cfg, s.host.symbols, self._clock(), self._mt5)
            else:
                kc = self._kc or self._client(s.cfg)
                bars = await fetch_warmup(self.app, s.cfg, s.host.symbols, self._fx, self._clock(), kc)
            await s.host.warm_up(bars)
            log.warning("strategy %s warmed up on %d historical bars", s.name, len(bars))
        except Exception as e:  # noqa: BLE001
            log.error("strategy %s warm-up failed, continuing without: %r", s.name, e)
            self._sink.emit("strategy_warmup_failed", name=s.name, error=repr(e))

    def _client(self, cfg: StrategyConfig) -> BinanceKlineClient:
        if self._http is None:
            self._http = httpx.AsyncClient()
        assert cfg.warmup_url is not None
        return BinanceKlineClient(self._http, cfg.warmup_url, timeout_s=cfg.warmup_timeout_s,
                                  retries=cfg.warmup_retries, backoff_max_s=5.0)

    def stopped(self, task: asyncio.Future[Any]) -> str:
        """Call when a runner task ended: alerts and returns why."""
        s = self.by_task(task)
        name = s.name if s else "?"
        if task.cancelled():
            reason = "cancelled"
        elif task.exception() is not None:
            reason = f"crashed: {task.exception()!r}"
        else:
            reason = (s.runner.stopped_reason if s and s.runner else None) or "returned"
        log.critical("strategy %s STOPPED (%s). Its open position is NOT closed.", name, reason)
        self._sink.emit("strategy_stopped", name=name, reason=reason)
        return reason

    async def close(self) -> None:
        for s in self.items:
            if s.task is not None and not s.task.done():
                s.task.cancel()
                with contextlib.suppress(BaseException):
                    await s.task
            await s.host.close()
        if self._http is not None:
            await self._http.aclose()
            self._http = None
