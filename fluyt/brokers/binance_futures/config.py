"""`binance_futures:` section of the config (Binance USD-M perpetual futures). No URLs, no keys.

Testnet (demo-fapi.binance.com) vs mainnet comes ONLY from AppConfig.is_live. Keys come ONLY from
env vars: BINANCE_FUTURES_TESTNET_API_KEY / _SECRET (paper) or BINANCE_FUTURES_API_KEY / _SECRET
(live). Per-symbol exchange leverage is NOT here: it is risk.symbols.<SYM>.leverage, so the risk
gate and the exchange always agree on it.
"""
from __future__ import annotations

from decimal import Decimal

from pydantic import Field

from fluyt.brokers.binance.config import BinanceConfig


class BinanceFuturesConfig(BinanceConfig):
    # Hard ceiling in the adapter, independent of the risk config: refuses to start if any symbol
    # asks for more. Keep it low (Timothy: 2x per symbol, <= 1.5x account).
    max_leverage: int = Field(default=3, ge=1, le=5)
    # Fee per fill when the trade query that reports the real commission fails (P&L only).
    # USD-M taker 0.05% (VIP 0, no BNB discount).
    taker_fee_rate: Decimal = Field(default=Decimal("0.0005"), ge=0, le=Decimal("0.01"))
