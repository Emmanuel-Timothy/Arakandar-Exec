"""Advisor section of the Fluyt config (`advisor:` in config/fluyt.yaml).

RECOMMENDATION ONLY. The advisor ranks Indonesian retail government bonds (SBN) and mutual funds
(reksa dana) and sends the top picks to Telegram. It never places orders, never imports the
executor or the risk gate, and runs as its own command (python -m fluyt advise), outside the
trading process. No secrets here: Telegram credentials come from env, the sources need no key.
"""
from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

Category = Literal["money_market", "fixed_income", "balanced", "equity", "protected", "global"]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class RiskPenalty(_Strict):
    """score = 1y return % - vol * annual volatility % - drawdown * |max drawdown %|"""
    vol: float = Field(default=0.5, ge=0)
    drawdown: float = Field(default=1.0, ge=0)


_DEFAULT_PENALTIES: dict[str, RiskPenalty] = {
    "money_market": RiskPenalty(vol=1.0, drawdown=2.0),  # should never fall: punish any dip hard
    "fixed_income": RiskPenalty(vol=0.5, drawdown=1.0),
    "balanced": RiskPenalty(vol=0.5, drawdown=0.5),
    "equity": RiskPenalty(vol=0.3, drawdown=0.3),
    "protected": RiskPenalty(vol=0.5, drawdown=1.0),
    "global": RiskPenalty(vol=0.3, drawdown=0.3),
}


class FundFilter(_Strict):
    currency: str = "IDR"
    min_aum_idr: float = Field(default=100e9, ge=0)     # Rp100 miliar: tiny funds can be closed
    min_history_days: int = Field(default=365, ge=0)    # need a full year of NAV to judge
    max_mgmt_fee_pct: float | None = Field(default=None, ge=0)
    max_redemption_fee_pct: float | None = Field(default=None, ge=0)
    sharia_only: bool = False
    exclude_name_regex: str | None = None               # e.g. "Terproteksi|Dollar"


class AdvisorConfig(_Strict):
    # Ranked fund categories. Default is the "play safe" set; add balanced/equity to see them.
    categories: list[Category] = ["money_market", "fixed_income"]
    top_n: int = Field(default=3, ge=1, le=10)
    filters: FundFilter = FundFilter()
    penalties: dict[Category, RiskPenalty] = dict(_DEFAULT_PENALTIES)  # type: ignore[arg-type]

    # pasardana: undocumented internal JSON API of pasardana.id (free, no key). It may change or
    # require a browser session without notice; a failed fetch falls back to the cache and files.
    sources: list[Literal["pasardana"]] = ["pasardana"]
    pasardana_url: str = "https://pasardana.id"
    # Pasardana `Currency` integer codes. UNVERIFIED mapping: funds with an unknown code are dropped.
    pasardana_currency_codes: dict[int, str] = {0: "IDR", 1: "USD"}
    max_snapshots: int = Field(default=600, ge=1)       # per-fund detail calls per run (~1.5s each)
    request_gap_s: float = Field(default=1.5, ge=0)     # politeness delay between calls
    http_timeout_s: float = Field(default=20.0, gt=0)
    http_retries: int = Field(default=2, ge=0)
    backoff_base_s: float = Field(default=5.0, ge=0)

    # Hand-made data: fund CSV (e.g. exported from Bibit/Bareksa) and the SBN offer list.
    fund_files: list[Path] = []
    sbn_files: list[Path] = [Path("config/sbn_retail.csv")]
    cache_file: Path | None = Path("state/advisor_funds.json")
    cache_max_age_days: float = Field(default=14.0, gt=0)  # older cache: report says it is stale

    # Benchmarks for the comparison line. UPDATE when they change (no reachable official API).
    bi_rate_pct: float = Field(default=6.25, ge=0)            # BI-Rate after the 16 Dec 2026 RDG
    deposit_rate_pct: float = Field(default=4.5, ge=0)        # typical 12m bank deposit (gross)
    deposit_tax_pct: float = Field(default=20.0, ge=0, le=100)
    sbn_coupon_tax_pct: float = Field(default=10.0, ge=0, le=100)  # PP 91/2021
    sbn_upcoming_days: int = Field(default=45, ge=0)          # list offers opening this soon

    interval_s: float = Field(default=7 * 86400.0, gt=0)      # `advise --loop` cadence (weekly)
    telegram: bool = True                                     # send with --send if env is set
