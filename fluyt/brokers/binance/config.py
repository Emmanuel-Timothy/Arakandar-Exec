"""`binance:` section of config/fluyt.yaml. No URLs and no keys here.

Testnet vs mainnet comes ONLY from AppConfig.is_live. Keys come ONLY from env vars:
BINANCE_TESTNET_API_KEY / BINANCE_TESTNET_API_SECRET (paper) or
BINANCE_API_KEY / BINANCE_API_SECRET (live).
"""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class BinanceConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    # Signed requests older than this at Binance are rejected. Small on purpose: after a submit
    # timeout, an order not visible once this window (+ grace) has passed can never be accepted.
    recv_window_ms: int = Field(default=3000, ge=100, le=60_000)
    not_found_grace_s: float = Field(default=1.0, ge=0)  # clock-skew margin on top of recv_window
    reconcile_max_wait_s: float = Field(default=1.0, ge=0)  # get_order waits at most this per call
    http_timeout_s: float = Field(default=4.0, gt=0)  # keep < executor.broker_timeout_s
    connect_timeout_s: float = Field(default=2.0, gt=0)
    rate_limit_headroom: float = Field(default=0.8, gt=0, le=1)  # refuse requests above this share
    startup_retries: int = Field(default=3, ge=0)
