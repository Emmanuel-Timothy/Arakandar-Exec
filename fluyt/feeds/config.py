"""`feeds:` section of the Fluyt config."""
from __future__ import annotations

from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, model_validator

BINANCE_TESTNET_WS = "wss://stream.testnet.binance.vision"
BINANCE_PUBLIC_WS = "wss://data-stream.binance.vision"  # mainnet market data only, no keys


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class FxRateConfig(_Strict):
    """How to turn 1 unit of a quote currency into account base currency.

    Exactly one source: `fixed_rate` (explicit peg), or a live reference pair on a feed
    (`venue` + `venue_symbol`, mid price; `invert` uses 1/mid). A live rate is refused (prices in
    that currency stop publishing, so the gate sees them go stale) when older than `max_age_s` or
    more than `max_deviation_pct` away from `expected_rate`.
    """

    fixed_rate: Decimal | None = Field(default=None, gt=0)
    venue: str | None = None
    venue_symbol: str | None = None
    invert: bool = False
    expected_rate: Decimal = Field(default=Decimal(1), gt=0)
    max_deviation_pct: Decimal = Field(default=Decimal(1), gt=0)
    max_age_s: float = Field(default=60.0, gt=0)

    @model_validator(mode="after")
    def _one_source(self) -> FxRateConfig:
        live = self.venue is not None or self.venue_symbol is not None
        if live and (self.venue is None or self.venue_symbol is None):
            raise ValueError("live fx rate needs both venue and venue_symbol")
        if live == (self.fixed_rate is not None):
            raise ValueError("fx rate needs exactly one of fixed_rate or venue+venue_symbol")
        return self


class ReconnectConfig(_Strict):
    backoff_base_s: float = Field(default=0.5, gt=0)
    backoff_max_s: float = Field(default=30.0, gt=0)
    jitter: float = Field(default=0.2, ge=0, le=1)  # +/- fraction of the delay
    healthy_after_s: float = Field(default=60.0, gt=0)  # a session this long resets backoff


class BinanceFeedConfig(_Strict):
    ws_url: str = BINANCE_TESTNET_WS  # BINANCE_PUBLIC_WS for real mainnet prices
    open_timeout_s: float = Field(default=10.0, gt=0)
    ping_interval_s: float = Field(default=20.0, gt=0)
    ping_timeout_s: float = Field(default=20.0, gt=0)
    max_conn_age_s: float = Field(default=23 * 3600.0, gt=0)  # Binance drops at 24h; leave earlier


class FeedsConfig(_Strict):
    stale_after_s: float = Field(default=5.0, gt=0)  # symbol_stale when no valid tick this long
    silent_after_s: float = Field(default=15.0, gt=0)  # no message at all -> reconnect
    watchdog_interval_s: float = Field(default=0.5, gt=0)
    max_spread_pct: Decimal = Field(default=Decimal(2), gt=0)  # wider/crossed books are skipped
    max_jump_pct: Decimal = Field(default=Decimal(10), gt=0)  # vs last published price
    jump_confirm_ticks: int = Field(default=3, ge=1)  # consecutive ticks needed to accept a jump
    subscriber_queue_size: int = Field(default=1000, gt=0)
    reconnect: ReconnectConfig = ReconnectConfig()
    fx: dict[str, FxRateConfig] = {}  # quote currency -> rate source
    binance: BinanceFeedConfig = BinanceFeedConfig()
