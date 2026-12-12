"""Fluyt configuration. Loaded from a YAML file; never contains secrets.

Paper mode is the default. Live mode requires BOTH `mode: live` and `live_confirmed: true`.
Path comes from the argument or FLUYT_CONFIG. FLUYT_MODE may force `paper` (never `live`).
"""
from __future__ import annotations

import os
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from fluyt.backtest.config import BacktestConfig
from fluyt.brokers.binance.config import BinanceConfig
from fluyt.brokers.oanda.config import OandaConfig
from fluyt.execution.config import ExecutorConfig
from fluyt.feeds.config import FeedsConfig
from fluyt.instruments import Instrument
from fluyt.models import AssetClass, TradingMode
from fluyt.monitoring.config import MonitoringConfig
from fluyt.strategy.config import StrategyConfig

_Pos = Field(gt=0)


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class SymbolLimit(_Strict):
    asset_class: AssetClass
    max_position_notional: Decimal | None = Field(default=None, gt=0)  # overrides class default


class RiskConfig(_Strict):
    # Per-asset (symbol) max |position| notional, by class default; symbols may override.
    max_position_notional_per_asset: dict[AssetClass, Decimal]
    # Max gross notional across all symbols of a class.
    max_position_notional_per_class: dict[AssetClass, Decimal]
    max_total_exposure: Decimal = _Pos
    max_order_notional: Decimal = _Pos  # fat-finger cap on a single order
    max_daily_loss: Decimal = _Pos  # positive number; halt when day PnL <= -max_daily_loss
    flatten_on_daily_loss: bool = False
    max_tick_age_s: float = Field(default=5.0, gt=0)
    max_tick_age_s_by_class: dict[AssetClass, float] = {}
    max_clock_skew_s: float = Field(default=2.0, ge=0)  # tick_ts may be at most this far in the future
    duplicate_window_s: float = Field(default=2.0, ge=0)  # same symbol/side/qty/price within window
    max_orders_per_minute: int = Field(default=60, gt=0)
    max_price_deviation_pct: Decimal = Field(default=Decimal("5"), gt=0)  # limit vs mark
    kill_switch_file: Path | None = None  # trading halts while this file exists
    kill_switch_allows_reducing: bool = False
    # An in-process trip (e.g. unknown order state) also creates kill_switch_file, so a restart
    # stays halted until a person deletes it.
    persist_kill_switch: bool = True
    day_rollover_utc: str = "00:00"  # daily loss limit resets here (HH:MM, UTC)
    symbols: dict[str, SymbolLimit] = {}  # only listed symbols may trade

    @model_validator(mode="after")
    def _complete(self) -> "RiskConfig":
        for name, d in (
            ("max_position_notional_per_asset", self.max_position_notional_per_asset),
            ("max_position_notional_per_class", self.max_position_notional_per_class),
        ):
            missing = [c.value for c in AssetClass if c not in d]
            if missing:
                raise ValueError(f"{name} missing classes: {missing}")
            if any(v <= 0 for v in d.values()):
                raise ValueError(f"{name} values must be > 0")
        if any(v <= 0 for v in self.max_tick_age_s_by_class.values()):
            raise ValueError("max_tick_age_s_by_class values must be > 0")
        if not self.symbols:
            raise ValueError("symbols: at least one tradable symbol required")
        from fluyt.risk.day import parse_hhmm  # local: fluyt.risk imports this module
        parse_hhmm(self.day_rollover_utc)
        return self

    def tick_age_limit(self, ac: AssetClass) -> float:
        return self.max_tick_age_s_by_class.get(ac, self.max_tick_age_s)

    def asset_limit(self, symbol: str) -> Decimal:
        s = self.symbols[symbol]
        return s.max_position_notional or self.max_position_notional_per_asset[s.asset_class]


class AppConfig(_Strict):
    mode: TradingMode = TradingMode.PAPER
    live_confirmed: bool = False
    risk: RiskConfig
    executor: ExecutorConfig = ExecutorConfig()
    base_currency: str = Field(default="USD", min_length=1)  # every price/notional the gate sees
    instruments: dict[str, Instrument] = {}  # internal symbol -> venue listing (feeds, adapters)
    feeds: FeedsConfig = FeedsConfig()
    binance: BinanceConfig | None = None  # broker adapter; feed settings live under feeds.binance
    oanda: OandaConfig | None = None  # broker adapter; feed settings live under feeds.oanda
    monitoring: MonitoringConfig = MonitoringConfig()
    backtest: BacktestConfig = BacktestConfig()  # simulation only; never read by live code
    strategies: dict[str, StrategyConfig] = {}  # name -> strategy; live only when enabled

    @model_validator(mode="after")
    def _live_guard(self) -> "AppConfig":
        if self.mode is TradingMode.LIVE and not self.live_confirmed:
            raise ValueError("mode: live requires live_confirmed: true")
        if self.binance and self.binance.http_timeout_s >= self.executor.broker_timeout_s:
            raise ValueError("binance.http_timeout_s must be < executor.broker_timeout_s")
        if self.oanda and self.oanda.http_timeout_s >= self.executor.broker_timeout_s:
            raise ValueError("oanda.http_timeout_s must be < executor.broker_timeout_s")
        return self

    @model_validator(mode="after")
    def _instruments(self) -> "AppConfig":
        unknown = sorted(set(self.instruments) - set(self.risk.symbols))
        if unknown:
            raise ValueError(f"instruments not in risk.symbols: {unknown}")
        no_fx = sorted({i.quote_ccy for i in self.instruments.values()
                        if i.quote_ccy != self.base_currency and i.quote_ccy not in self.feeds.fx})
        if no_fx:
            raise ValueError(f"no feeds.fx rate to {self.base_currency} for quote currencies: {no_fx}")
        return self

    @model_validator(mode="after")
    def _strategies(self) -> "AppConfig":
        for name, s in self.strategies.items():
            sym = s.params.get("symbol")
            if sym is not None and sym not in self.instruments:
                raise ValueError(f"strategies.{name}: symbol {sym!r} not in instruments")
        return self

    @property
    def is_live(self) -> bool:
        return self.mode is TradingMode.LIVE and self.live_confirmed


def load_config(path: str | Path | None = None, env: dict[str, str] | None = None) -> AppConfig:
    env = dict(os.environ) if env is None else env
    p = Path(path or env.get("FLUYT_CONFIG", "config/fluyt.yaml"))
    raw: dict[str, Any] = yaml.safe_load(p.read_text()) or {}
    forced = env.get("FLUYT_MODE", "").strip().lower()
    if forced == TradingMode.PAPER:
        raw["mode"] = TradingMode.PAPER.value
    elif forced:
        raise ValueError("FLUYT_MODE may only force 'paper'; set live in the config file")
    return AppConfig.model_validate(raw)
