"""`strategies:` section of the Fluyt config. One entry per strategy instance, keyed by name.

A strategy only trades live when `enabled: true` AND `python -m fluyt run` is started (paper and
testnet by default). Backtests may run any entry, enabled or not:
  python -m fluyt.backtest run --strategy <name> ...
"""
from __future__ import annotations

import functools
import importlib
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from fluyt.backtest.data import interval_s
from fluyt.strategy.base import Strategy
from fluyt.strategy.host import StrategyFactory


class StrategyConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    spec: str = Field(pattern=r"^[A-Za-z_][\w.]*:[A-Za-z_]\w*$")  # "package.module:ClassName"
    params: dict[str, Any] = {}  # keyword arguments for the class
    enabled: bool = False  # live only; never enabled by default
    interval: str = "1h"  # bar size, Binance kline names: 1m, 5m, 1h, ...
    host_mode: Literal["process", "inline"] = "process"  # process: own worker, off the event loop
    host_timeout_s: float = Field(default=5.0, gt=0)  # per on_bar/on_fill call
    max_consecutive_errors: int = Field(default=3, gt=0)  # then the strategy is stopped
    # Live warm-up: this many completed historical bars are fed to Strategy.warm_up before trading.
    # 0 = none (the strategy warms up on live bars). Fetched from warmup_url, which MUST be the
    # same venue as the live price feed (testnet history for testnet prices). MetaTrader 5 symbols
    # read their history from the running terminal instead: no warmup_url.
    warmup_bars: int = Field(default=0, ge=0, le=1000)
    warmup_interval: str | None = None  # bar size of the warm-up history (default: interval)
    warmup_url: str | None = None  # Binance REST base, e.g. https://testnet.binance.vision
    warmup_timeout_s: float = Field(default=10.0, gt=0)
    warmup_retries: int = Field(default=3, ge=0)

    @field_validator("interval", "warmup_interval")
    @classmethod
    def _interval(cls, v: str | None) -> str | None:
        if v is not None:
            interval_s(v)
        return v

    @property
    def interval_s(self) -> int:
        return interval_s(self.interval)

    def factory(self) -> StrategyFactory:
        """Picklable zero-arg factory (module-level class + kwargs). Builds one instance now so a bad
        spec or bad params fail at startup, before anything connects."""
        mod, _, name = self.spec.partition(":")
        try:
            cls = getattr(importlib.import_module(mod), name)
        except (ImportError, AttributeError) as e:
            raise ValueError(f"strategy spec {self.spec!r}: {e}") from None
        if not (isinstance(cls, type) and issubclass(cls, Strategy)):
            raise ValueError(f"strategy spec {self.spec!r} is not a Strategy subclass")
        f = functools.partial(cls, **self.params)
        try:
            f()
        except (TypeError, ValueError) as e:
            raise ValueError(f"strategy {self.spec!r} params {self.params}: {e}") from None
        return f
