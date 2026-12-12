"""Market data feeds: one asyncio task per feed; prices reach the risk gate in base currency."""
from fluyt.feeds.base import Feed, FeedHealth, Reconnect
from fluyt.feeds.binance import BinanceFeed
from fluyt.feeds.oanda import OandaFeed
from fluyt.feeds.book import PriceBook, PriceSink, Tick
from fluyt.feeds.config import FeedsConfig, FxRateConfig
from fluyt.feeds.events import FeedEvent, FeedEventKind
from fluyt.feeds.fx import FxRates
from fluyt.feeds.manager import FeedManager

__all__ = [
    "BinanceFeed", "Feed", "OandaFeed", "FeedEvent", "FeedEventKind", "FeedHealth", "FeedManager", "FeedsConfig",
    "FxRateConfig", "FxRates", "PriceBook", "PriceSink", "Reconnect", "Tick",
]
