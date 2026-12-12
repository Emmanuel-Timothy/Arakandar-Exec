from __future__ import annotations

from decimal import Decimal
from typing import Any

from fluyt.config import AppConfig
from fluyt.strategy import Bar

T0 = 1_767_225_600.0  # 2026-01-01T00:00:00Z


def app_config(backtest: dict[str, Any] | None = None, risk: dict[str, Any] | None = None,
               **kw: Any) -> AppConfig:
    r: dict[str, Any] = {
        "max_position_notional_per_asset": {c: 1_000_000 for c in ("stock", "fx", "crypto", "commodity")},
        "max_position_notional_per_class": {c: 1_000_000 for c in ("stock", "fx", "crypto", "commodity")},
        "max_total_exposure": 1_000_000, "max_order_notional": 100_000, "max_daily_loss": 100_000,
        "symbols": {"BTCUSD": {"asset_class": "crypto"}, "ETHUSD": {"asset_class": "crypto"}},
    }
    r.update(risk or {})
    raw: dict[str, Any] = {
        "risk": r,
        "instruments": {
            "BTCUSD": {"venue": "binance", "venue_symbol": "BTCUSDT", "base_asset": "BTC", "quote_ccy": "USDT"},
            "ETHUSD": {"venue": "binance", "venue_symbol": "ETHUSDT", "base_asset": "ETH", "quote_ccy": "USDT"},
        },
        "feeds": {"fx": {"USDT": {"fixed_rate": 1}}},
        "backtest": {"fee_bps": 0, "slippage_bps": 0, "latency_s": 0.25, "max_volume_participation": None,
                     "initial_cash": 100_000, **(backtest or {})},
        **kw,
    }
    return AppConfig.model_validate(raw)


def bars(symbol: str, closes: list[str], *, opens: list[str] | None = None, step: float = 3600,
         t0: float = T0, volume: str = "1000") -> list[Bar]:
    """Bar i spans [t0+i*step, t0+(i+1)*step). open defaults to the previous close (first: own close)."""
    out = []
    for i, c in enumerate(closes):
        o = Decimal(opens[i]) if opens else Decimal(closes[i - 1] if i else c)
        cl = Decimal(c)
        out.append(Bar(symbol, t0 + i * step, t0 + (i + 1) * step, o, max(o, cl), min(o, cl), cl, Decimal(volume)))
    return out
