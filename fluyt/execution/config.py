"""Executor section of the Fluyt config (`executor:` in config/fluyt.yaml).

Live/paper is NOT set here: it comes from AppConfig.is_live (mode: live + live_confirmed: true).
Flatten-on-daily-loss comes from risk.flatten_on_daily_loss.
"""
from __future__ import annotations

from decimal import Decimal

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
    # Durable order journal (client ids, in-flight orders, fills, day rollovers). Losing or
    # sharing this file between two running instances defeats restart safety.
    journal_path: str = "state/orders.jsonl"
    journal_fsync: bool = True
    reconcile_interval_s: float = Field(default=15.0, gt=0)  # retry unresolved orders this often
    restart_settle_s: float = Field(default=10.0, ge=0)  # min order age before "not found" is final
    position_check_s: float = Field(default=300.0, gt=0)  # compare gate positions to broker balances
    # Leveraged brokers (MarginSource): refresh equity + liquidation prices for the risk gate this
    # often. Keep well under risk.margin.max_margin_age_s or entries get rejected as stale.
    margin_check_s: float = Field(default=30.0, gt=0)
    # Broker may hold up to this % less than the gate (e.g. Binance takes buy fees in the coin).
    position_tolerance_pct: Decimal = Field(default=Decimal("1"), ge=0, lt=100)
    # ...or a shortfall worth less than this (base ccy): rounding dust left after sells.
    position_dust_notional: Decimal = Field(default=Decimal("2"), ge=0)
    log_queue_maxsize: int = Field(default=10_000, gt=0)
