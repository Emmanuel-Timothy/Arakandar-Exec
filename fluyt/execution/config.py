"""Executor section of the Fluyt config (`executor:` in config/fluyt.yaml).

Live/paper is NOT set here: it comes from AppConfig.is_live (mode: live + live_confirmed: true).
Flatten-on-daily-loss comes from risk.flatten_on_daily_loss.
"""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class ExecutorConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    queue_maxsize: int = Field(default=1000, gt=0)
    max_quote_age_s: float = Field(default=5.0, gt=0)  # mark price handed to the risk gate
    broker_timeout_s: float = Field(default=5.0, gt=0)
    broker_retries: int = Field(default=3, ge=0)
    backoff_base_s: float = Field(default=0.25, ge=0)
    backoff_max_s: float = Field(default=5.0, ge=0)
    flatten_on_kill: bool = False  # also needs risk.kill_switch_allows_reducing: true
    kill_poll_s: float = Field(default=0.1, gt=0)  # how often the kill switch / sentinel is polled
    log_path: str = "logs/executor.jsonl"
    log_queue_maxsize: int = Field(default=10_000, gt=0)
