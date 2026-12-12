from __future__ import annotations

from decimal import Decimal

import pytest
import yaml
from pydantic import ValidationError

from fluyt.config import AppConfig, load_config
from fluyt.feeds.config import FxRateConfig
from fluyt.feeds.fx import FxRates
from tests.feeds.conftest import EXAMPLE, T0, USDT_LIVE, Clock


def raw() -> dict:
    return yaml.safe_load(EXAMPLE.read_text())


def test_example_loads_with_instruments_and_fx():
    app = load_config(EXAMPLE, env={})
    assert app.base_currency == "USD"
    assert app.instruments["BTCUSD"].venue_symbol == "BTCUSDT"
    assert app.feeds.fx["USDT"].invert


def test_instrument_must_be_tradable_symbol():
    r = raw()
    r["instruments"]["SOLUSD"] = {"venue": "binance", "venue_symbol": "SOLUSDT", "base_asset": "SOL", "quote_ccy": "USDT"}
    with pytest.raises(ValidationError, match="not in risk.symbols"):
        AppConfig.model_validate(r)


def test_foreign_quote_currency_requires_fx_rate():
    r = raw()
    del r["feeds"]["fx"]["USDT"]
    with pytest.raises(ValidationError, match="no feeds.fx rate to USD"):
        AppConfig.model_validate(r)


def test_base_currency_quote_needs_no_fx():
    r = raw()
    r["feeds"]["fx"] = {}
    for ins in r["instruments"].values():
        ins["quote_ccy"] = "USD"
    AppConfig.model_validate(r)


@pytest.mark.parametrize("kw", [{}, {"fixed_rate": 1, "venue": "binance", "venue_symbol": "X"},
                                {"venue": "binance"}, {"fixed_rate": 0}])
def test_fx_source_must_be_exactly_one(kw):
    with pytest.raises(ValidationError):
        FxRateConfig(**kw)


def test_fx_base_and_fixed():
    fx = FxRates("USD", {"EUR": FxRateConfig(fixed_rate=Decimal("1.1"))}, Clock())
    assert fx.rate("USD") == 1
    assert fx.to_base("EUR", Decimal(10)) == Decimal("11.0")
    assert fx.to_base("GBP", Decimal(10)) is None  # unconfigured -> fail closed


def test_fx_live_invert_age_and_depeg():
    clock = Clock()
    fx = FxRates("USD", {"USDT": USDT_LIVE}, clock)
    assert fx.rate("USDT") is None  # no reference yet
    assert "no USDT reference" in fx.check("USDT")[1]
    fx.on_reference("USDT", Decimal("1.0010"), T0)  # USDC costs 1.001 USDT -> 1 USDT = 0.999 USD
    assert fx.rate("USDT") == 1 / Decimal("1.0010")
    clock.t = T0 + 61
    assert fx.rate("USDT") is None and "old" in fx.check("USDT")[1]
    fx.on_reference("USDT", Decimal("1.05"), clock.t)  # 4.8% depeg
    assert fx.rate("USDT") is None and "deviates" in fx.check("USDT")[1]
    fx.on_reference("USDT", Decimal(1), clock.t - 1)  # older than current: ignored
    assert fx.rate("USDT") is None


def test_fx_non_positive_reference_refused():
    fx = FxRates("USD", {"USDT": USDT_LIVE}, Clock())
    fx.on_reference("USDT", Decimal(0), T0)
    assert fx.rate("USDT") is None
