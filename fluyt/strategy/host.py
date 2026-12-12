"""Runs a strategy off the event loop. mode="process": the strategy lives in its own single-worker
process (state stays there, heavy compute never blocks the loop). mode="inline": same process,
called directly (backtests, which themselves run outside the live process; and tests)."""
from __future__ import annotations

import asyncio
import multiprocessing as mp
from collections.abc import Callable
import signal
from concurrent.futures import ProcessPoolExecutor
from typing import Literal

from fluyt.models import Fill
from fluyt.strategy.base import Bar, OrderIntent, PortfolioView, Strategy

StrategyFactory = Callable[[], Strategy]  # must be picklable for process mode (module-level)

_worker_strategy: Strategy | None = None


def _w_init(factory: StrategyFactory) -> None:
    global _worker_strategy
    # Ctrl-C reaches the whole process group: the main process shuts the worker down cleanly, so the
    # worker itself ignores SIGINT (otherwise it dies mid-call with a KeyboardInterrupt traceback).
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    _worker_strategy = factory()


def _w_meta() -> tuple[str, tuple[str, ...]]:
    assert _worker_strategy is not None
    return _worker_strategy.strategy_id, tuple(_worker_strategy.symbols)


def _w_on_bar(bar: Bar, view: PortfolioView) -> list[OrderIntent]:
    assert _worker_strategy is not None
    return list(_worker_strategy.on_bar(bar, view))


def _w_warm_up(bars: list[Bar]) -> None:
    assert _worker_strategy is not None
    _worker_strategy.warm_up(bars)


def _w_on_fill(fill: Fill) -> None:
    assert _worker_strategy is not None
    _worker_strategy.on_fill(fill)


class StrategyError(Exception):
    """The strategy raised, timed out, or returned something invalid. No orders result."""


class StrategyHost:
    def __init__(self, factory: StrategyFactory, mode: Literal["process", "inline"] = "process",
                 timeout_s: float = 5.0) -> None:
        if mode not in ("process", "inline"):
            raise ValueError(f"mode must be process or inline, got {mode!r}")
        self._factory, self.mode, self.timeout_s = factory, mode, timeout_s
        self._pool: ProcessPoolExecutor | None = None
        self._inline: Strategy | None = None
        self.strategy_id = ""
        self.symbols: tuple[str, ...] = ()

    async def start(self) -> None:
        if self.mode == "inline":
            self._inline = self._factory()
            self.strategy_id, self.symbols = self._inline.strategy_id, tuple(self._inline.symbols)
            return
        self._pool = ProcessPoolExecutor(1, mp_context=mp.get_context("spawn"), initializer=_w_init,
                                         initargs=(self._factory,))
        # first call also pays process start-up: allow extra time
        self.strategy_id, self.symbols = await self._call(_w_meta, timeout=self.timeout_s + 30)

    async def on_bar(self, bar: Bar, view: PortfolioView) -> list[OrderIntent]:
        if self._inline is not None:
            try:
                out = list(self._inline.on_bar(bar, view))
            except Exception as e:  # noqa: BLE001
                raise StrategyError(f"on_bar raised: {e!r}") from e
        else:
            out = await self._call(_w_on_bar, bar, view)
        if not all(isinstance(i, OrderIntent) for i in out):
            raise StrategyError("on_bar must return list[OrderIntent]")
        return out

    async def on_fill(self, fill: Fill) -> None:
        if self._inline is not None:
            try:
                self._inline.on_fill(fill)
            except Exception as e:  # noqa: BLE001
                raise StrategyError(f"on_fill raised: {e!r}") from e
        else:
            await self._call(_w_on_fill, fill)

    async def warm_up(self, bars: list[Bar]) -> None:
        if self._inline is not None:
            try:
                self._inline.warm_up(bars)
            except Exception as e:  # noqa: BLE001
                raise StrategyError(f"warm_up raised: {e!r}") from e
        else:
            await self._call(_w_warm_up, list(bars), timeout=self.timeout_s + 30)

    async def close(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=False, cancel_futures=True)
            self._pool = None

    async def _call(self, fn, *args, timeout: float | None = None):  # type: ignore[no-untyped-def]
        if self._pool is None:
            raise StrategyError("host not started")
        loop = asyncio.get_running_loop()
        try:
            return await asyncio.wait_for(loop.run_in_executor(self._pool, fn, *args),
                                          timeout or self.timeout_s)
        except TimeoutError as e:
            raise StrategyError(f"{fn.__name__} timed out after {timeout or self.timeout_s}s") from e
        except Exception as e:  # noqa: BLE001 - includes BrokenProcessPool
            raise StrategyError(f"{fn.__name__} failed: {e!r}") from e
