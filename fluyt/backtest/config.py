"""`backtest:` section of the Fluyt config. Simulation assumptions live here, never in code."""
from __future__ import annotations

from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field


class BacktestConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    initial_cash: Decimal = Field(default=Decimal(10_000), gt=0)  # account base currency
    fee_bps: Decimal = Field(default=Decimal(10), ge=0)  # Binance spot taker 0.10%
    slippage_bps: Decimal = Field(default=Decimal(2), ge=0)  # adverse, on top of the fill bar's open
    latency_s: float = Field(default=0.25, ge=0)  # signal (bar close) -> order reaches the venue
    max_fill_wait_s: float = Field(default=300.0, gt=0)  # no bar this soon after latency -> rejected
    # Max fraction of the fill bar's volume one order may take; the rest is unfilled (IOC).
    # None disables. With a cap, a zero-volume bar fills nothing.
    max_volume_participation: Decimal | None = Field(default=Decimal("0.1"), gt=0, le=1)
    allow_short: bool = False  # Binance spot: cannot sell more than held
    enforce_cash: bool = True  # buys need cash for notional + fee
    # Perpetual futures funding, charged on |position| x mark of EVERY open position (long or short:
    # conservative, the real sign flips) pro rata per second. 0 = spot (no funding).
    funding_bps_per_8h: Decimal = Field(default=Decimal(0), ge=0)
    # Quote currency -> base currency for historical prices. Falls back to feeds.fx fixed_rate.
    # A live reference rate (USDT via USDCUSDT) is NOT reconstructed: set it here explicitly.
    fx_rates: dict[str, Decimal] = {}
    annualization_days: int = Field(default=365, gt=0)  # 365 for 24/7 crypto, ~252 for stocks
    data_dir: str = "data/klines"
    binance_data_url: str = "https://data-api.binance.vision"  # public mainnet market data, no keys
    oanda_data_url: str = "https://api-fxpractice.oanda.com"  # needs OANDA_PRACTICE_API_TOKEN in env
    http_timeout_s: float = Field(default=10.0, gt=0)
    http_retries: int = Field(default=5, ge=0)
