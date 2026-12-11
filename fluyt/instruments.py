"""Shared instrument map: internal symbol (Order.symbol, risk.symbols key) -> venue listing.

Feeds publish prices for the INTERNAL symbol, converted to the account base currency.
Broker adapters map Order.symbol -> venue_symbol through the same map. Order.qty is in base_asset units.
"""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class Instrument(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    venue: str = Field(min_length=1)  # e.g. "binance"
    venue_symbol: str = Field(min_length=1)  # e.g. "BTCUSDT"
    base_asset: str = Field(min_length=1)  # e.g. "BTC" (unit of Order.qty)
    quote_ccy: str = Field(min_length=1)  # e.g. "USDT" (currency the venue quotes in)
