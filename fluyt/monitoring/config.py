"""Monitoring section of the Fluyt config (`monitoring:` in config/fluyt.yaml).

No secrets here: the Telegram bot token and chat id come only from env
(FLUYT_TELEGRAM_BOT_TOKEN, FLUYT_TELEGRAM_CHAT_ID).
"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from fluyt.models import AssetClass

SeverityName = Literal["info", "warning", "critical"]


class MonitoringConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    sinks: list[Literal["log", "telegram"]] = ["log"]
    telegram_min_severity: SeverityName = "warning"
    poll_s: float = Field(default=1.0, gt=0)            # how often conditions are re-checked
    renotify_s: float = Field(default=900.0, gt=0)      # repeat an unresolved alert this often
    feed_stale_s: float = Field(default=10.0, gt=0)     # default: no data / old data -> alert
    feed_stale_s_by_feed: dict[str, float] = {}
    position_price_stale_s: float = Field(default=30.0, gt=0)  # held symbol with no fresh price
    position_price_stale_s_by_class: dict[AssetClass, float] = {}
    event_queue_maxsize: int = Field(default=10_000, gt=0)
    sink_queue_maxsize: int = Field(default=1_000, gt=0)
    sink_timeout_s: float = Field(default=10.0, gt=0)  # per send attempt
    sink_retries: int = Field(default=3, ge=0)
    backoff_base_s: float = Field(default=1.0, ge=0)
    backoff_max_s: float = Field(default=30.0, ge=0)
    # External dead-man heartbeat: pings env FLUYT_HEARTBEAT_URL (e.g. a healthchecks.io check).
    heartbeat_interval_s: float = Field(default=60.0, gt=0)  # set the service's period to match
    heartbeat_timeout_s: float = Field(default=10.0, gt=0)
    heartbeat_retries: int = Field(default=2, ge=0)
    heartbeat_required: bool = False  # true: refuse to start without FLUYT_HEARTBEAT_URL
