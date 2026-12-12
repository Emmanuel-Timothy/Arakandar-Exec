"""`oanda:` section of config/fluyt.yaml. No URLs and no tokens here.

Practice vs live comes ONLY from AppConfig.is_live. Token + account id come ONLY from env:
OANDA_PRACTICE_API_TOKEN / OANDA_PRACTICE_ACCOUNT_ID (paper) or OANDA_API_TOKEN / OANDA_ACCOUNT_ID
(live). See fluyt.oanda.
"""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class OandaConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    http_timeout_s: float = Field(default=4.0, gt=0)  # keep < executor.broker_timeout_s
    connect_timeout_s: float = Field(default=2.0, gt=0)
    # After a submit whose outcome is unknown, "OANDA has no order with this client id" is only
    # believed this long after the request was sent (a slow request could still land before).
    not_found_grace_s: float = Field(default=5.0, ge=0)
    reconcile_max_wait_s: float = Field(default=1.0, ge=0)  # get_order waits at most this per call
    max_requests_per_s: int = Field(default=50, gt=0, le=100)  # OANDA allows ~100/s per connection
    startup_retries: int = Field(default=3, ge=0)
    order_tag: str = Field(default="fluyt", pattern=r"^[A-Za-z0-9_-]{1,32}$")  # clientExtensions.tag
