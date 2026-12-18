"""Records the advisor ranks, plus the CSV/JSON loaders for hand-made data and the cache."""
from __future__ import annotations

import csv
import json
import math
import re
from dataclasses import asdict, dataclass, fields
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from fluyt.advisor.config import Category

CATEGORIES: tuple[str, ...] = ("money_market", "fixed_income", "balanced", "equity", "protected", "global")
_CAT_ALIASES = {
    "pasar uang": "money_market", "money market": "money_market", "rdpu": "money_market",
    "pendapatan tetap": "fixed_income", "fixed income": "fixed_income", "rdpt": "fixed_income",
    "campuran": "balanced", "mixed": "balanced", "saham": "equity", "indeks": "equity", "index": "equity",
    "terproteksi": "protected", "global": "global",
}


class DataError(ValueError):
    """Bad row or file in hand-made data."""


def parse_category(s: str) -> Category:
    k = s.strip().lower().replace("-", " ").replace("_", " ")
    cat = _CAT_ALIASES.get(k, k.replace(" ", "_"))
    if cat not in CATEGORIES:
        raise DataError(f"unknown fund category {s!r}")
    return cat  # type: ignore[return-value]


def parse_date(s: str) -> date:
    """ISO (2026-12-18, with or without time), DD-MM-YYYY, DD/MM/YYYY, or .NET /Date(ms)/."""
    s = s.strip()
    if m := re.fullmatch(r"/Date\((-?\d+)(?:[+-]\d{4})?\)/", s):
        return datetime.fromtimestamp(int(m.group(1)) / 1000, timezone.utc).date()
    if m := re.fullmatch(r"(\d{1,2})[-/](\d{1,2})[-/](\d{4})", s):
        return date(int(m.group(3)), int(m.group(2)), int(m.group(1)))
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date()
    except ValueError:
        raise DataError(f"bad date {s!r}") from None


def parse_pct(s: Any) -> float | None:
    """'Maks 0,30%' / '0.3' / 0.3 -> 0.3. Empty or no number -> None."""
    if s is None:
        return None
    if isinstance(s, (int, float)):
        return float(s) if math.isfinite(s) else None
    m = re.search(r"-?\d+(?:[.,]\d+)?", str(s))
    return float(m.group(0).replace(",", ".")) if m else None


def _num(s: str) -> float | None:
    s = s.strip().replace("_", "")
    return float(s) if s else None


def _bool(s: str) -> bool:
    return s.strip().lower() in ("1", "true", "yes", "y", "ya", "syariah", "sharia")


@dataclass(frozen=True, slots=True)
class Fund:
    id: str
    name: str
    category: Category
    currency: str = "IDR"
    manager: str = ""
    sharia: bool = False
    aum_idr: float | None = None
    inception: date | None = None
    history_days: int | None = None        # span of the NAV history behind the stats
    return_1y_pct: float | None = None     # NAV change, net of the fund's own fees
    vol_1y_pct: float | None = None        # annualized
    max_drawdown_pct: float | None = None  # <= 0
    mgmt_fee_pct: float | None = None      # max, from the prospectus
    sub_fee_pct: float | None = None
    red_fee_pct: float | None = None
    min_sub_idr: float | None = None
    as_of: date | None = None
    source: str = ""

    def to_json(self) -> dict[str, Any]:
        d = asdict(self)
        for k in ("inception", "as_of"):
            d[k] = d[k].isoformat() if d[k] else None
        return d

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> Fund:
        names = {f.name for f in fields(cls)}
        d = {k: v for k, v in d.items() if k in names}
        for k in ("inception", "as_of"):
            d[k] = date.fromisoformat(d[k]) if d.get(k) else None
        return cls(**d)


@dataclass(frozen=True, slots=True)
class SbnOffer:
    series: str
    kind: str                 # ORI, SR, SBR, ST, SWR, FR
    tenor_years: float
    coupon_pct: float         # fixed coupon, or the floating series' current (= floor) coupon
    floating: bool            # SBR/ST: coupon floats with the BI-Rate, never below the floor
    offer_start: date
    offer_end: date
    tradable: bool            # ORI/SR trade on the secondary market; SBR/ST do not
    min_buy_idr: float = 1e6
    note: str = ""

    @property
    def sharia(self) -> bool:
        return self.kind in ("SR", "ST", "SWR")


FUND_COLUMNS = ("name", "category", "return_1y_pct")


def load_fund_csv(path: Path) -> list[Fund]:
    """Columns: name, category, return_1y_pct required; optional id, currency, manager, sharia,
    aum_idr, inception, history_days, vol_1y_pct, max_drawdown_pct, mgmt_fee_pct, sub_fee_pct,
    red_fee_pct, min_sub_idr, as_of."""
    out: list[Fund] = []
    with path.open(newline="", encoding="utf-8-sig") as f:
        rows = csv.DictReader(line for line in f if not line.lstrip().startswith("#"))
        miss = [c for c in FUND_COLUMNS if c not in (rows.fieldnames or [])]
        if miss:
            raise DataError(f"{path}: missing columns {miss}")
        for i, r in enumerate(rows, 2):
            r = {k: (v or "").strip() for k, v in r.items() if k}
            if not r["name"]:
                continue
            try:
                out.append(Fund(
                    id=r.get("id") or f"file:{r['name']}", name=r["name"],
                    category=parse_category(r["category"]), currency=r.get("currency") or "IDR",
                    manager=r.get("manager", ""), sharia=_bool(r.get("sharia", "")),
                    aum_idr=_num(r.get("aum_idr", "")),
                    inception=parse_date(r["inception"]) if r.get("inception") else None,
                    history_days=int(float(r["history_days"])) if r.get("history_days") else None,
                    return_1y_pct=_num(r["return_1y_pct"]), vol_1y_pct=_num(r.get("vol_1y_pct", "")),
                    max_drawdown_pct=_num(r.get("max_drawdown_pct", "")),
                    mgmt_fee_pct=_num(r.get("mgmt_fee_pct", "")), sub_fee_pct=_num(r.get("sub_fee_pct", "")),
                    red_fee_pct=_num(r.get("red_fee_pct", "")), min_sub_idr=_num(r.get("min_sub_idr", "")),
                    as_of=parse_date(r["as_of"]) if r.get("as_of") else None, source=f"file:{path.name}"))
            except (DataError, ValueError) as e:
                raise DataError(f"{path}:{i}: {e}") from None
    return out


SBN_COLUMNS = ("series", "kind", "tenor_years", "coupon_pct", "coupon_type", "offer_start", "offer_end")


def load_sbn_csv(path: Path) -> list[SbnOffer]:
    """Columns: series, kind, tenor_years, coupon_pct, coupon_type (fixed|floating), offer_start,
    offer_end; optional tradable (default: ORI/SR yes), min_buy_idr, note. '#' rows are comments."""
    out: list[SbnOffer] = []
    with path.open(newline="", encoding="utf-8-sig") as f:
        rows = csv.DictReader(line for line in f if not line.lstrip().startswith("#"))
        miss = [c for c in SBN_COLUMNS if c not in (rows.fieldnames or [])]
        if miss:
            raise DataError(f"{path}: missing columns {miss}")
        for i, r in enumerate(rows, 2):
            r = {k: (v or "").strip() for k, v in r.items() if k}
            if not r["series"]:
                continue
            try:
                kind = r["kind"].upper()
                ctype = r["coupon_type"].lower()
                if ctype not in ("fixed", "floating"):
                    raise DataError(f"coupon_type must be fixed or floating, got {ctype!r}")
                start, end = parse_date(r["offer_start"]), parse_date(r["offer_end"])
                if end < start:
                    raise DataError("offer_end before offer_start")
                out.append(SbnOffer(
                    series=r["series"], kind=kind, tenor_years=float(r["tenor_years"]),
                    coupon_pct=float(r["coupon_pct"]), floating=ctype == "floating",
                    offer_start=start, offer_end=end,
                    tradable=_bool(r["tradable"]) if r.get("tradable") else kind in ("ORI", "SR", "FR"),
                    min_buy_idr=float(r["min_buy_idr"]) if r.get("min_buy_idr") else 1e6,
                    note=r.get("note", "")))
            except (DataError, ValueError) as e:
                raise DataError(f"{path}:{i}: {e}") from None
    return out


def save_cache(path: Path, funds: list[Fund], fetched_ts: float) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps({"fetched_ts": fetched_ts, "funds": [f.to_json() for f in funds]}))
    tmp.replace(path)


def load_cache(path: Path) -> tuple[list[Fund], float]:
    d = json.loads(path.read_text())
    return [Fund.from_json(x) for x in d["funds"]], float(d["fetched_ts"])
