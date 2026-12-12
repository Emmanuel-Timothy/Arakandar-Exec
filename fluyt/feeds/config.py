"""`feeds:` section of the Fluyt config."""
from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

BINANCE_TESTNET_WS = "wss://stream.testnet.binance.vision"
BINANCE_PUBLIC_WS = "wss://data-stream.binance.vision"  # mainnet market data only, no keys
BINANCE_FUTURES_TESTNET_WS = "wss://fstream.binancefuture.com"  # USD-M futures testnet
BINANCE_FUTURES_WS = "wss://fstream.binance.com"  # USD-M futures mainnet market data, no keys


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


class BinanceFuturesFeedConfig(BinanceFeedConfig):
    ws_url: str = BINANCE_FUTURES_TESTNET_WS  # BINANCE_FUTURES_WS for real mainnet prices


class OandaFeedConfig(_Strict):
    """OANDA v20 pricing stream. Practice vs live and the token come from the app mode + env
    (fluyt.oanda), never from here. OANDA sends a price only when it changes and a heartbeat every
    ~5s; on each heartbeat the last TRADEABLE price is re-published with the receive time, because
    a live stream with no new price means the price is unchanged. A price not updated for
    restamp_max_age_s is no longer re-published (goes stale -> orders rejected)."""

    open_timeout_s: float = Field(default=10.0, gt=0)
    restamp_max_age_s: float = Field(default=300.0, gt=0)
    max_conn_age_s: float = Field(default=6 * 3600.0, gt=0)  # periodic fresh connection
    max_line_bytes: int = Field(default=1 << 16, gt=0)


class Mt5FeedConfig(_Strict):
    """MetaTrader 5 prices, polled from the local terminal (the Python API has no push). A price
    is published when the terminal's tick changes; an unchanged tick is re-published with the
    receive time (the terminal answered, so the price is current) until it is restamp_max_age_s
    old, then it goes stale (orders rejected). Nothing is published while the terminal reports
    no connection to the broker's trade server."""

    poll_interval_s: float = Field(default=0.25, gt=0)
    call_timeout_s: float = Field(default=2.0, gt=0)  # one poll; slower -> reconnect
    restamp_max_age_s: float = Field(default=120.0, gt=0)


class ReplayConfig(_Strict):
    """Replay feed (fluyt.feeds.replay): quotes from a CSV instead of the venue feeds, for
    end-to-end runs without network. Paper + --broker sim only (refused otherwise). Each time
    step of the file is published `step_s` apart, stamped with the local clock, through the
    normal PriceBook path (spread/jump/FX checks). on_end: loop (start again), hold (re-publish
    the last prices every step), stop (publish nothing more: prices go stale, orders rejected)."""

    path: Path
    step_s: float = Field(default=1.0, gt=0)
    on_end: Literal["loop", "hold", "stop"] = "hold"
    start_step: int = Field(default=0, ge=0)  # skip this many time steps of the file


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
    binance_futures: BinanceFuturesFeedConfig = BinanceFuturesFeedConfig()
    oanda: OandaFeedConfig = OandaFeedConfig()
    mt5: Mt5FeedConfig = Mt5FeedConfig()
    # Stale alerts for a symbol whose market (Instrument.hours) is closed are suppressed; this long
    # after a reopen it still counts as closed, so the first prices have time to arrive.
    market_open_grace_s: float = Field(default=600.0, ge=0)
    replay: ReplayConfig | None = None  # set: replay a CSV instead of connecting to any venue
