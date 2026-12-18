"""Ranking. Pure functions: no I/O, deterministic for a given date."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date

from fluyt.advisor.config import AdvisorConfig
from fluyt.advisor.models import Fund, SbnOffer


@dataclass(frozen=True, slots=True)
class RankedFund:
    fund: Fund
    score: float
    flags: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SbnView:
    offer: SbnOffer
    net_coupon_pct: float
    status: str  # "open" | "upcoming" | "secondary"
    days: int    # days left (open) / days until it opens (upcoming)


@dataclass
class Ranking:
    funds: dict[str, list[RankedFund]] = field(default_factory=dict)  # category -> top N
    excluded: dict[str, int] = field(default_factory=dict)            # reason -> count
    sbn: list[SbnView] = field(default_factory=list)


def eligible(f: Fund, cfg: AdvisorConfig, today: date) -> str | None:
    """None if the fund may be ranked, else the reason it may not."""
    flt = cfg.filters
    if f.category not in cfg.categories:
        return "category"
    if f.currency != flt.currency:
        return "currency"
    if flt.sharia_only and not f.sharia:
        return "not sharia"
    if f.return_1y_pct is None:
        return "no 1y return"
    if f.aum_idr is not None and f.aum_idr < flt.min_aum_idr:
        return "AUM too small"
    hist = f.history_days
    if hist is None and f.inception is not None:
        hist = (today - f.inception).days
    if hist is not None and hist < flt.min_history_days:
        return "history too short"
    if flt.max_mgmt_fee_pct is not None and (f.mgmt_fee_pct or 0) > flt.max_mgmt_fee_pct:
        return "mgmt fee too high"
    if flt.max_redemption_fee_pct is not None and (f.red_fee_pct or 0) > flt.max_redemption_fee_pct:
        return "redemption fee too high"
    if flt.exclude_name_regex and re.search(flt.exclude_name_regex, f.name, re.I):
        return "name excluded"
    if f.as_of is not None and (today - f.as_of).days > 14:
        return "NAV stale"
    return None


def score(f: Fund, cfg: AdvisorConfig) -> float:
    p = cfg.penalties.get(f.category)
    s = f.return_1y_pct or 0.0
    if p is not None:
        s -= p.vol * (f.vol_1y_pct or 0.0) + p.drawdown * abs(f.max_drawdown_pct or 0.0)
    return s


def flags(f: Fund, cfg: AdvisorConfig) -> tuple[str, ...]:
    out: list[str] = []
    if f.aum_idr is None:
        out.append("AUM unknown")
    if f.vol_1y_pct is None and f.max_drawdown_pct is None:
        out.append("no risk data")
    if f.category == "money_market" and (f.return_1y_pct or 0) > cfg.bi_rate_pct + 2:
        out.append("return far above BI-Rate: check why")  # money market should track short rates
    if f.category == "money_market" and (f.max_drawdown_pct or 0) < -0.5:
        out.append("NAV fell >0.5%")
    if (f.red_fee_pct or 0) > 0:
        out.append(f"redemption fee up to {f.red_fee_pct:g}%")
    return tuple(out)


def rank_funds(funds: list[Fund], cfg: AdvisorConfig, today: date, r: Ranking) -> None:
    seen: dict[str, Fund] = {}
    for f in funds:  # one record per fund name: a later source (files) overrides an earlier one
        seen[f.name.lower()] = f
    by_cat: dict[str, list[RankedFund]] = {c: [] for c in cfg.categories}
    for f in seen.values():
        why = eligible(f, cfg, today)
        if why:
            r.excluded[why] = r.excluded.get(why, 0) + 1
            continue
        by_cat[f.category].append(RankedFund(f, score(f, cfg), flags(f, cfg)))
    for c, lst in by_cat.items():
        lst.sort(key=lambda x: (-x.score, x.fund.name))
        r.funds[c] = lst[: cfg.top_n]


def rank_sbn(offers: list[SbnOffer], cfg: AdvisorConfig, today: date, r: Ranking) -> None:
    keep = 1 - cfg.sbn_coupon_tax_pct / 100
    out: list[SbnView] = []
    for o in offers:
        net = o.coupon_pct * keep
        if o.offer_start <= today <= o.offer_end:
            out.append(SbnView(o, net, "open", (o.offer_end - today).days))
        elif today < o.offer_start and (o.offer_start - today).days <= cfg.sbn_upcoming_days:
            out.append(SbnView(o, net, "upcoming", (o.offer_start - today).days))
        elif today > o.offer_end and o.tradable and (today - o.offer_end).days <= 365:
            out.append(SbnView(o, net, "secondary", 0))
    order = {"open": 0, "upcoming": 1, "secondary": 2}
    out.sort(key=lambda v: (order[v.status], -v.net_coupon_pct, v.offer.series))
    r.sbn = out


def rank(funds: list[Fund], offers: list[SbnOffer], cfg: AdvisorConfig, today: date) -> Ranking:
    r = Ranking()
    rank_funds(funds, cfg, today, r)
    rank_sbn(offers, cfg, today, r)
    return r
