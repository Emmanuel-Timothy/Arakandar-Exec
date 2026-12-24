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

from fluyt.advisor.config import AdvisorConfig
from fluyt.backtest.config import BacktestConfig
from fluyt.brokers.binance.config import BinanceConfig
from fluyt.brokers.binance_futures.config import BinanceFuturesConfig
from fluyt.brokers.mt5.config import Mt5Config
from fluyt.brokers.oanda.config import OandaConfig
from fluyt.execution.config import ExecutorConfig
from fluyt.feeds.config import FeedsConfig
from fluyt.instruments import Instrument
from fluyt.models import AssetClass, TradingMode
from fluyt.monitoring.config import MonitoringConfig
from fluyt.news.config import NewsConfig
from fluyt.strategy.config import StrategyConfig

_Pos = Field(gt=0)


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class SymbolLimit(_Strict):
    asset_class: AssetClass
    max_position_notional: Decimal | None = Field(default=None, gt=0)  # overrides class default
    max_order_notional: Decimal | None = Field(default=None, gt=0)  # tighter single-order cap
    # Short positions. None = class default: allowed except crypto without `leverage` (spot).
    allow_short: bool | None = None
    # Exchange leverage for a margined symbol (perps). Set on the exchange by the adapter at start
    # and enables the risk gate's margin checks (needs risk.margin). None = unleveraged.
    leverage: int | None = Field(default=None, ge=1)


class MarginConfig(_Strict):
    """Exchange-margin limits for symbols with `leverage` (perps). The account-wide cap is
    risk.leverage (effective leverage vs equity), which these symbols require; liquidation prices
    come from the broker via the reconciler every executor.account_check_s."""

    max_symbol_leverage: int = Field(default=2, ge=1, le=10)  # highest per-symbol leverage allowed
    # No adding to a position closer than this to its liquidation price (and a critical alert).
    min_liquidation_distance_pct: Decimal = Field(default=Decimal(25), gt=0, lt=100)
    # Config check only: estimated liquidation distance at a fresh entry = 1/leverage - this.
    maintenance_margin_rate: Decimal = Field(default=Decimal("0.005"), ge=0, lt=1)
    # Adding to an open leveraged position needs liquidation prices no older than this.
    max_liquidation_age_s: float = Field(default=120.0, gt=0)


class LeverageConfig(_Strict):
    """Effective-leverage cap, independent of what the broker allows (a 100x account is fine; 100x
    of real exposure is not). effective leverage = gross notional of ALL open positions and pending
    orders / equity. Non-reducing orders that would push it above max_effective_leverage are
    rejected; exits always pass.

    equity = capital + P&L since the gate's state began (realized + unrealized), or the broker's
    reported equity when that is lower and fresh (Reconciler.check_account -> RiskGate.update_account).
    `capital` is the money the bot may treat as its account: set it to what you deposited (or less).
    A bigger broker balance never raises the cap above capital-based sizing."""

    capital: Decimal = _Pos
    max_effective_leverage: Decimal = Field(default=Decimal("1.5"), gt=0, le=5)
    # Broker equity / margin snapshot older than this is ignored (or blocks entries, see below).
    max_account_age_s: float = Field(default=120.0, gt=0)
    # Live on a margin broker: no new entries without a fresh broker equity snapshot.
    require_broker_equity: bool = False
    # Broker margin level (equity / used margin, %). Below min_margin_level_pct new entries are
    # rejected; below margin_alert_level_pct the monitor sends a CRITICAL alert. Brokers usually
    # stop out at 20-50%. At 1.5x effective on a 100x account the level is ~6,700%.
    min_margin_level_pct: Decimal = Field(default=Decimal(1000), gt=0)
    margin_alert_level_pct: Decimal = Field(default=Decimal(500), gt=0)


class RiskConfig(_Strict):
    # Per-asset (symbol) max |position| notional, by class default; symbols may override.
    max_position_notional_per_asset: dict[AssetClass, Decimal]
    # Max gross notional across all symbols of a class.
    max_position_notional_per_class: dict[AssetClass, Decimal]
    max_total_exposure: Decimal = _Pos
    max_order_notional: Decimal = _Pos  # fat-finger cap on a single order (all symbols)
    # Tighter single-order caps by class; a symbol's own max_order_notional can tighten further.
    # The smallest applicable cap wins. Reducing orders are exempt (bounded by the position).
    max_order_notional_per_class: dict[AssetClass, Decimal] = {}
    max_daily_loss: Decimal = _Pos  # positive number; halt when day PnL <= -max_daily_loss
    flatten_on_daily_loss: bool = False
    max_tick_age_s: float = Field(default=5.0, gt=0)
    max_tick_age_s_by_class: dict[AssetClass, float] = {}
    max_clock_skew_s: float = Field(default=2.0, ge=0)  # tick_ts may be at most this far in the future
    duplicate_window_s: float = Field(default=2.0, ge=0)  # same symbol/side/qty/price within window
    max_orders_per_minute: int = Field(default=60, gt=0)  # all strategies together
    # Per strategy_id (risk_flatten exempt); strategy_max_orders_per_minute overrides by id.
    max_orders_per_minute_per_strategy: int = Field(default=30, gt=0)
    strategy_max_orders_per_minute: dict[str, int] = {}
    # Reduce-only: only orders that shrink a position pass (no new entries, no flips). On while
    # reduce_only is true, while reduce_only_file exists (python -m fluyt reduce-only), or after
    # RiskGate.set_reduce_only(). Deleting the file lifts it; no restart needed.
    reduce_only: bool = False
    reduce_only_file: Path | None = None
    # Cooldowns. After a position in a symbol is closed (or flipped), new entries in that symbol
    # wait cooldown_after_exit_s. After max_consecutive_losses losing round trips in a row (any
    # symbol, fees included) all new entries pause for loss_streak_pause_s. 0 disables either.
    cooldown_after_exit_s: float = Field(default=60.0, ge=0)
    max_consecutive_losses: int = Field(default=3, ge=0)
    loss_streak_pause_s: float = Field(default=3600.0, ge=0)
    # For the cooldown / loss-streak round-trip bookkeeping only: a position worth at most this
    # (base currency) counts as closed, e.g. the fee dust a Binance exit leaves behind.
    flat_dust_notional: Decimal = Field(default=Decimal(5), ge=0)
    max_price_deviation_pct: Decimal = Field(default=Decimal("5"), gt=0)  # limit vs mark
    kill_switch_file: Path | None = None  # trading halts while this file exists
    kill_switch_allows_reducing: bool = False
    # An in-process trip (e.g. unknown order state) also creates kill_switch_file, so a restart
    # stays halted until a person deletes it.
    persist_kill_switch: bool = True
    day_rollover_utc: str = "00:00"  # daily loss limit resets here (HH:MM, UTC)
    symbols: dict[str, SymbolLimit] = {}  # only listed symbols may trade
    margin: MarginConfig | None = None  # required when any symbol sets `leverage`
    leverage: LeverageConfig | None = None  # effective-leverage cap vs equity (None: off)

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
        if any(v <= 0 for v in self.max_order_notional_per_class.values()):
            raise ValueError("max_order_notional_per_class values must be > 0")
        if any(v <= 0 for v in self.strategy_max_orders_per_minute.values()):
            raise ValueError("strategy_max_orders_per_minute values must be > 0")
        if self.max_consecutive_losses and not self.loss_streak_pause_s:
            raise ValueError("max_consecutive_losses needs loss_streak_pause_s > 0 (or set it to 0)")
        if any(v <= 0 for v in self.max_tick_age_s_by_class.values()):
            raise ValueError("max_tick_age_s_by_class values must be > 0")
        if not self.symbols:
            raise ValueError("symbols: at least one tradable symbol required")
        from fluyt.risk.day import parse_hhmm  # local: fluyt.risk imports this module
        parse_hhmm(self.day_rollover_utc)
        for name, s in self.symbols.items():
            if s.leverage is None:
                continue
            m = self.margin
            if m is None:
                raise ValueError(f"symbols.{name}: leverage needs a risk.margin section")
            if self.leverage is None or not self.leverage.require_broker_equity:
                raise ValueError(f"symbols.{name}: leverage needs risk.leverage with "
                                 "require_broker_equity: true (no entries without fresh exchange equity)")
            if s.leverage > m.max_symbol_leverage:
                raise ValueError(f"symbols.{name}: leverage {s.leverage} > margin.max_symbol_leverage "
                                 f"{m.max_symbol_leverage}")
            dist = (Decimal(1) / s.leverage - m.maintenance_margin_rate) * 100
            if dist < m.min_liquidation_distance_pct:
                raise ValueError(f"symbols.{name}: at {s.leverage}x a fresh position liquidates after "
                                 f"~{dist:.1f}%, below margin.min_liquidation_distance_pct "
                                 f"{m.min_liquidation_distance_pct}")
        return self

    def short_allowed(self, symbol: str) -> bool:
        s = self.symbols[symbol]
        if s.allow_short is not None:
            return s.allow_short
        return s.asset_class is not AssetClass.CRYPTO or s.leverage is not None

    def tick_age_limit(self, ac: AssetClass) -> float:
        return self.max_tick_age_s_by_class.get(ac, self.max_tick_age_s)

    def order_limit(self, symbol: str) -> Decimal:
        """Single-order notional cap for symbol: smallest of global, class and symbol caps."""
        s = self.symbols[symbol]
        caps = [self.max_order_notional, self.max_order_notional_per_class.get(s.asset_class),
                s.max_order_notional]
        return min(c for c in caps if c is not None)

    def strategy_rate_limit(self, strategy_id: str) -> int:
        return self.strategy_max_orders_per_minute.get(strategy_id, self.max_orders_per_minute_per_strategy)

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
    # USD-M perpetuals adapter (shorts, isolated margin); feed settings under feeds.binance_futures
    binance_futures: BinanceFuturesConfig | None = None
    oanda: OandaConfig | None = None  # broker adapter; feed settings live under feeds.oanda
    mt5: Mt5Config | None = None  # broker adapter; feed settings live under feeds.mt5
    monitoring: MonitoringConfig = MonitoringConfig()
    news: NewsConfig = NewsConfig()  # scheduled-event entry blackouts (off unless enabled)
    advisor: AdvisorConfig = AdvisorConfig()  # SBN/reksa dana picks; recommend-only, never trades
    backtest: BacktestConfig = BacktestConfig()  # simulation only; never read by live code
    strategies: dict[str, StrategyConfig] = {}  # name -> strategy; live only when enabled

    @model_validator(mode="after")
    def _live_guard(self) -> "AppConfig":
        if self.mode is TradingMode.LIVE and not self.live_confirmed:
            raise ValueError("mode: live requires live_confirmed: true")
        if self.binance and self.binance.http_timeout_s >= self.executor.broker_timeout_s:
            raise ValueError("binance.http_timeout_s must be < executor.broker_timeout_s")
        bf = self.binance_futures
        if bf and bf.http_timeout_s >= self.executor.broker_timeout_s:
            raise ValueError("binance_futures.http_timeout_s must be < executor.broker_timeout_s")
        if self.oanda and self.oanda.http_timeout_s >= self.executor.broker_timeout_s:
            raise ValueError("oanda.http_timeout_s must be < executor.broker_timeout_s")
        if self.mt5 and self.mt5.call_timeout_s + self.mt5.reconcile_max_wait_s >= self.executor.broker_timeout_s:
            raise ValueError("mt5.call_timeout_s + mt5.reconcile_max_wait_s must be < executor.broker_timeout_s")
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
        for sym, i in self.instruments.items():
            if i.venue == "binance_futures" and self.risk.symbols[sym].leverage is None:
                raise ValueError(f"instruments.{sym} is a perpetual: set risk.symbols.{sym}.leverage")
            if i.venue == "binance" and self.risk.symbols[sym].leverage is not None:
                raise ValueError(f"instruments.{sym} is Binance spot: risk.symbols.{sym}.leverage must be unset")
        return self

    @model_validator(mode="after")
    def _strategies(self) -> "AppConfig":
        for name, s in self.strategies.items():
            sym = s.params.get("symbol")
            if sym is not None and sym not in self.instruments:
                raise ValueError(f"strategies.{name}: symbol {sym!r} not in instruments")
            for leg in s.params.get("legs") or ():
                if leg not in self.instruments:
                    raise ValueError(f"strategies.{name}: leg {leg!r} not in instruments")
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
