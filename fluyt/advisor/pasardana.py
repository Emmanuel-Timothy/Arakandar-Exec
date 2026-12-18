"""pasardana.id fund source (read-only; no orders anywhere near here).

The endpoints are pasardana.id's own undocumented JSON API, as used by its fund search page:
  /api/FundSearchResult/GetAll?pageBegin=N&pageLength=100&sortField=Name&sortOrder=ASC
      -> [{Id, Name, Type, Currency, Sharia, ExchangeTradedFund, Index, IpoDate, ...}]
  /api/FundService/GetSnapshot?fundId=ID&snapshotTimestamp=undefined&username=anonymous
      -> {Detail: {MaxSubscriptionFee, MaxRedemptionFee, MaxInvestmentManagerFee, MinSubNum, ...},
          NetAssetValues: [{Date, Value}], AssetUnderManagements: [{Date, Value}], Performances: [...]}
They are not a public API (no documentation, may change without notice). Checked live 2026-12-18:
plain HTTPS works, the list already carries AUM/YearlyReturn/LastUpdate (used to pre-filter), the
snapshot holds ~240 daily NAVs (one year), returns are fractions, and unknown fee fields read
"0,999%". The client still loads /fund/search first in case the site starts requiring cookies.
Any failure raises SourceError; the caller falls back to the cache and hand-made files.
"""
from __future__ import annotations

import asyncio
import logging
import math
import random
from collections.abc import Awaitable, Callable, Sequence
from datetime import date, timedelta
from typing import Any

import httpx

from fluyt.advisor.config import AdvisorConfig
from fluyt.advisor.models import DataError, Fund, parse_date, parse_pct

log = logging.getLogger(__name__)

# Pasardana `Type` codes (from open-source scrapers; Index/ETF flags are separate booleans).
TYPE_CODES: dict[int, str] = {0: "balanced", 1: "equity", 2: "fixed_income", 3: "money_market",
                              4: "protected", 7: "global"}
PAGE = 100
_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
       "Chrome/120.0 Safari/537.36")

GetJson = Callable[[str], Awaitable[Any]]


class SourceError(RuntimeError):
    """The source could not be read (network, blocked, changed format)."""


def nav_stats(points: Sequence[tuple[date, float]], as_of: date | None = None
              ) -> tuple[float | None, float | None, float | None, int]:
    """(1y return %, annualized vol %, max drawdown % (<=0), history days) from NAV points.
    The 1y return needs a point at or before as_of - 365 days (within 10 days); else None."""
    pts = sorted((d, v) for d, v in points if v and v > 0 and math.isfinite(v))
    if len(pts) < 2:
        return None, None, None, 0
    end_d, end_v = pts[-1] if as_of is None else max((p for p in pts if p[0] <= as_of), default=pts[-1])
    window = [p for p in pts if p[0] <= end_d]
    hist = (end_d - window[0][0]).days
    target = end_d - timedelta(days=365)
    base = [p for p in window if p[0] <= target]
    ret = None
    if base and (target - base[-1][0]).days <= 10:
        ret = (end_v / base[-1][1] - 1) * 100
    elif not base and hist >= 358:  # pasardana serves ~240 trading days: may start a day or two late
        ret = (end_v / window[0][1] - 1) * 100
    yr = [p for p in window if p[0] >= target]
    # Log returns per observation, de-trended by the average daily drift and scaled by sqrt(gap):
    # a Monday NAV that carries three days of money-market accrual is not volatility.
    obs = [(math.log(b[1] / a[1]), (b[0] - a[0]).days) for a, b in zip(yr, yr[1:]) if b[0] > a[0]]
    vol = None
    if len(obs) >= 20:
        mu = sum(r for r, _ in obs) / sum(g for _, g in obs)
        z = [(r - mu * g) / math.sqrt(g) for r, g in obs]
        vol = math.sqrt(sum(x * x for x in z) / (len(z) - 1) * 365) * 100
    peak, mdd = yr[0][1], 0.0
    for _, v in yr:
        peak = max(peak, v)
        mdd = min(mdd, v / peak - 1)
    return ret, vol, mdd * 100, hist


def _series(items: Any) -> list[tuple[date, float]]:
    out: list[tuple[date, float]] = []
    for it in items or []:
        try:
            v = float(it.get("Value"))
            out.append((parse_date(str(it.get("Date"))), v))
        except (DataError, TypeError, ValueError, AttributeError):
            continue
    return out


def _frac_pct(x: Any) -> float | None:
    """Pasardana returns are fractions (-0.0511 = -5.11%)."""
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v * 100 if math.isfinite(v) else None


def _fee(*vals: Any) -> float | None:
    """First usable fee. Pasardana fills unknown fee fields with 0,999%: treat that as unknown."""
    for v in vals:
        f = parse_pct(v)
        if f is not None and abs(f - 0.999) > 1e-9:
            return f
    return None


def _perf_1y(perfs: Any) -> float | None:
    """Fallback when the NAV history is short: Performances[] entry for 12 months."""
    for p in perfs or []:
        if str(p.get("Period", "")).strip().lower() in ("12", "1 tahun", "1y"):
            return _frac_pct(p.get("Return"))
    return None


def parse_list_item(it: dict[str, Any], cfg: AdvisorConfig) -> dict[str, Any] | None:
    """Pre-filter from the list call: returns kwargs for Fund or None if out of scope."""
    try:
        fid = int(it["Id"])
    except (KeyError, TypeError, ValueError):
        return None
    if fid == 0 or not it.get("Name"):
        return None
    cat = "equity" if it.get("Index") or it.get("ExchangeTradedFund") else TYPE_CODES.get(_int(it.get("Type")))
    ccy = cfg.pasardana_currency_codes.get(_int(it.get("Currency")))
    if cat not in cfg.categories or ccy != cfg.filters.currency:
        return None
    sharia = bool(it.get("Sharia"))
    if cfg.filters.sharia_only and not sharia:
        return None
    ipo = None
    if it.get("IpoDate"):
        try:
            ipo = parse_date(str(it["IpoDate"]))
        except DataError:
            pass
    aum = it.get("AssetUnderManagement")
    aum = float(aum) if isinstance(aum, (int, float)) else None
    if aum is not None and aum < cfg.filters.min_aum_idr:
        return None
    last = None
    if it.get("LastUpdate"):
        try:
            last = parse_date(str(it["LastUpdate"]))
        except DataError:
            pass
    if last is not None and (date.today() - last).days > 14:
        return None  # stale NAV: would be skipped anyway, save the detail call
    return {"id": f"pasardana:{fid}", "name": str(it["Name"]).strip(), "category": cat, "currency": ccy,
            "sharia": sharia, "inception": ipo, "source": "pasardana",
            "manager": str(it.get("InvestmentManagerName") or ""), "aum_idr": aum,
            "return_1y_pct": _frac_pct(it.get("YearlyReturn")),
            "mgmt_fee_pct": _fee(it.get("InvestmentManagerFee")), "as_of": last}


def _int(x: Any) -> int:
    try:
        return int(x)
    except (TypeError, ValueError):
        return -1


def parse_snapshot(base: dict[str, Any], snap: dict[str, Any]) -> Fund:
    """base: parse_list_item output (its list-level return/AUM/fee are fallbacks)."""
    det = snap.get("Detail") or {}
    navs = _series(snap.get("NetAssetValues"))
    aums = _series(snap.get("AssetUnderManagements"))
    ret, vol, mdd, hist = nav_stats(navs)
    if ret is None:
        ret = _perf_1y(snap.get("Performances"))
    if ret is None:
        ret = base.get("return_1y_pct")
    if hist and base.get("inception"):  # the snapshot holds ~1y of NAV; age comes from the IPO date
        hist = max(hist, (max(navs)[0] - base["inception"]).days)
    keep = {k: v for k, v in base.items() if k not in ("return_1y_pct", "aum_idr", "mgmt_fee_pct", "as_of")}
    return Fund(**keep, aum_idr=max(aums)[1] if aums else base.get("aum_idr"), history_days=hist or None,
                return_1y_pct=ret, vol_1y_pct=vol, max_drawdown_pct=mdd,
                mgmt_fee_pct=_fee(det.get("InvestmentManagerFee"), det.get("MaxInvestmentManagerFee"))
                if det else base.get("mgmt_fee_pct"),
                sub_fee_pct=_fee(det.get("SubscriptionFee"), det.get("MaxSubscriptionFee")),
                red_fee_pct=_fee(det.get("RedemptionFee"), det.get("MaxRedemptionFee")),
                min_sub_idr=parse_pct(det.get("MinSubNum")),
                as_of=max(navs)[0] if navs else base.get("as_of"))


class PasardanaClient:
    def __init__(self, cfg: AdvisorConfig, get_json: GetJson | None = None,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
        self.cfg, self._get_json, self._sleep = cfg, get_json, sleep
        self._client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> PasardanaClient:
        if self._get_json is None:
            self._client = httpx.AsyncClient(
                base_url=self.cfg.pasardana_url, timeout=self.cfg.http_timeout_s, follow_redirects=True,
                headers={"User-Agent": _UA, "Accept": "application/json, text/plain, */*",
                         "Referer": f"{self.cfg.pasardana_url}/fund/search"})
            try:  # session cookies (e.g. a request-verification token) set by the search page
                await self._client.get("/fund/search", headers={"Accept": "text/html"})
            except httpx.HTTPError as e:
                await self._client.aclose()
                raise SourceError(f"pasardana unreachable: {type(e).__name__}") from None
        return self

    async def __aexit__(self, *exc: object) -> None:
        if self._client is not None:
            await self._client.aclose()

    async def _http_json(self, path: str) -> Any:
        assert self._client is not None
        r = await self._client.get(path)
        if r.status_code in (401, 403):
            raise SourceError(f"pasardana refused ({r.status_code}): may need a browser session")
        r.raise_for_status()
        if "json" not in r.headers.get("content-type", ""):
            raise SourceError("pasardana returned HTML, not JSON (format changed or session needed)")
        return r.json()

    async def get(self, path: str) -> Any:
        attempt = 0
        while True:
            try:
                fetch = self._get_json or self._http_json
                return await asyncio.wait_for(fetch(path), self.cfg.http_timeout_s * 1.5)
            except SourceError:
                raise
            except (httpx.HTTPStatusError,) as e:
                if e.response.status_code < 500 and e.response.status_code != 429:
                    raise SourceError(f"pasardana HTTP {e.response.status_code}") from None
                err: Exception = e
            except (httpx.HTTPError, TimeoutError, OSError, ValueError) as e:
                err = e
            if attempt >= self.cfg.http_retries:
                raise SourceError(f"pasardana {path.split('?')[0]}: {type(err).__name__}") from None
            await self._sleep(self.cfg.backoff_base_s * 2**attempt * (0.5 + random.random() / 2))
            attempt += 1

    async def list_funds(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for page in range(1, 100):
            batch = await self.get(f"/api/FundSearchResult/GetAll?pageBegin={page}&pageLength={PAGE}"
                                   "&sortField=Name&sortOrder=ASC")
            if not isinstance(batch, list):
                raise SourceError("pasardana fund list is not a JSON array (format changed)")
            out += [b for b in (parse_list_item(x, self.cfg) for x in batch if isinstance(x, dict)) if b]
            if len(batch) < PAGE:
                break
            await self._sleep(self.cfg.request_gap_s)
        return out

    async def fetch(self) -> list[Fund]:
        """In-scope funds with stats. Oldest first (IPO date) so young funds are the ones cut by
        max_snapshots; they would fail min_history_days anyway."""
        base = await self.list_funds()
        if not base:
            raise SourceError("pasardana returned no funds in scope (format or currency codes changed?)")
        min_age = date.today() - timedelta(days=self.cfg.filters.min_history_days)
        base = [b for b in base if b["inception"] is None or b["inception"] <= min_age]
        base.sort(key=lambda b: b["inception"] or date.min)
        funds: list[Fund] = []
        failed = 0
        for b in base[: self.cfg.max_snapshots]:
            await self._sleep(self.cfg.request_gap_s)
            fid = b["id"].split(":", 1)[1]
            try:
                snap = await self.get(f"/api/FundService/GetSnapshot?fundId={fid}"
                                      "&snapshotTimestamp=undefined&username=anonymous")
                if isinstance(snap, dict):
                    funds.append(parse_snapshot(b, snap))
            except SourceError as e:
                failed += 1
                log.warning("pasardana snapshot %s (%s) failed: %s", fid, b["name"], e)
                if failed >= 5 and not funds:
                    raise
        if len(base) > self.cfg.max_snapshots:
            log.info("pasardana: %d funds in scope, detailed the oldest %d (advisor.max_snapshots)",
                     len(base), self.cfg.max_snapshots)
        return funds
