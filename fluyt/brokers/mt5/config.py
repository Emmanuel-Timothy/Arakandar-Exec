"""`mt5:` section of config/fluyt.yaml (broker adapter). No logins, passwords or servers here.

Demo vs live comes ONLY from AppConfig.is_live; credentials ONLY from env (see fluyt.mt5).
"""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class Mt5Config(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    call_timeout_s: float = Field(default=3.0, gt=0)  # one terminal call; + reconcile_max_wait_s < executor.broker_timeout_s
    connect_timeout_ms: int = Field(default=10_000, gt=0)  # terminal initialize/login
    # Identifies this bot's orders (cancel_all, reconcile). Pick another value per running bot.
    magic: int = Field(default=861_001, gt=0, lt=2**31)
    # Max price slippage in points for instant/request execution symbols (ignored by brokers that
    # use market execution). LIMIT orders use the distance to the limit instead.
    deviation_points: int = Field(default=20, ge=0, le=10_000)
    # After a submit whose outcome is unknown, "no such order" is only believed this long after the
    # request (a slow request may still land), and history is searched this far back after a restart.
    not_found_grace_s: float = Field(default=10.0, ge=0)
    reconcile_max_wait_s: float = Field(default=1.0, ge=0)
    history_lookback_days: int = Field(default=7, gt=0, le=60)
    startup_retries: int = Field(default=3, ge=0)
