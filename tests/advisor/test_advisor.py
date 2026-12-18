from __future__ import annotations

import ast
import asyncio
import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest

from fluyt.advisor.config import AdvisorConfig, FundFilter
from fluyt.advisor.models import (
    DataError, Fund, load_cache, load_fund_csv, load_sbn_csv, parse_category, parse_date, parse_pct, save_cache,
)
from fluyt.advisor.pasardana import PasardanaClient, SourceError, nav_stats, parse_list_item, parse_snapshot
from fluyt.advisor.runner import run_once
from fluyt.advisor.scoring import eligible, rank
from fluyt.monitoring.alerts import SinkError, TransientSinkError

TODAY = date(2026, 12, 18)


def _cfg(tmp_path: Path, **kw: Any) -> AdvisorConfig:
    base: dict[str, Any] = {"cache_file": tmp_path / "cache.json", "sbn_files": [], "request_gap_s": 0,
                            "backoff_base_s": 0}
    base.update(kw)
    return AdvisorConfig(**base)


def _fund(name: str, cat: str = "money_market", ret: float = 5.0, **kw: Any) -> Fund:
    d: dict[str, Any] = {"id": name, "name": name, "category": cat, "return_1y_pct": ret, "aum_idr": 1e12,
                         "history_days": 800, "vol_1y_pct": 0.2, "max_drawdown_pct": 0.0, "as_of": TODAY}
    d.update(kw)
    return Fund(**d)


def _navs(days: int, daily: float, start: date = TODAY) -> list[dict[str, Any]]:
    out, v = [], 1000.0
    for i in range(days, -1, -1):
        d = start - timedelta(days=i)
        if d.weekday() < 5:
            out.append({"Date": d.isoformat() + "T00:00:00", "Value": round(v, 6)})
        v *= 1 + daily
    return out


# ---- parsing ------------------------------------------------------------------------------
def test_parse_helpers() -> None:
    assert parse_pct("Maks 0,30%") == 0.3 and parse_pct("") is None and parse_pct(1.5) == 1.5
    assert parse_date("/Date(1766016000000)/") == date(2025, 12, 18)
    assert parse_date("18-12-2026") == parse_date("2026-12-18T07:00:00Z") == TODAY
    assert parse_category("Pasar Uang") == "money_market" and parse_category("saham") == "equity"
    with pytest.raises(DataError):
        parse_category("crypto")


def test_sbn_csv(tmp_path: Path) -> None:
    p = tmp_path / "s.csv"
    p.write_text("# comment\nseries,kind,tenor_years,coupon_pct,coupon_type,offer_start,offer_end\n"
                 "ORI031,ori,3,6.5,fixed,2027-01-10,2027-02-05\nST018,ST,2,6.6,floating,2027-01-01,2027-01-20\n")
    a, b = load_sbn_csv(p)
    assert a.kind == "ORI" and a.tradable and not a.floating and not a.sharia
    assert b.floating and not b.tradable and b.sharia
    p.write_text("series,kind,tenor_years,coupon_pct,coupon_type,offer_start,offer_end\n"
                 "X,ORI,3,6,variable,2027-01-10,2027-02-05\n")
    with pytest.raises(DataError, match="coupon_type"):
        load_sbn_csv(p)


def test_repo_files_load() -> None:
    root = Path(__file__).resolve().parents[2]
    assert load_sbn_csv(root / "config/sbn_retail.csv")
    assert load_fund_csv(root / "config/reksadana.example.csv")[0].category == "money_market"


def test_fund_csv_and_cache_roundtrip(tmp_path: Path) -> None:
    p = tmp_path / "f.csv"
    p.write_text("name,category,return_1y_pct,aum_idr,inception\nA,pendapatan tetap,7.1,5e11,2019-01-01\n")
    (f,) = load_fund_csv(p)
    assert f.category == "fixed_income" and f.aum_idr == 5e11 and f.inception == date(2019, 1, 1)
    save_cache(tmp_path / "c.json", [f], 123.0)
    assert load_cache(tmp_path / "c.json") == ([f], 123.0)


# ---- NAV stats / pasardana parsing --------------------------------------------------------
def test_nav_stats_steady_growth() -> None:
    pts = [(parse_date(x["Date"]), x["Value"]) for x in _navs(400, 0.0002)]
    ret, vol, mdd, hist = nav_stats(pts)
    assert ret == pytest.approx(((1.0002) ** 365 - 1) * 100, rel=0.02)
    assert vol is not None and vol < 0.1 and mdd == 0.0 and hist >= 395


def test_nav_stats_short_history_has_no_1y() -> None:
    pts = [(parse_date(x["Date"]), x["Value"]) for x in _navs(200, 0.0002)]
    assert nav_stats(pts)[0] is None


def test_parse_list_item_filters(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    ok = {"Id": 5, "Name": "RDPU X", "Type": 3, "Currency": 0, "Sharia": False, "IpoDate": "2018-01-01",
          "AssetUnderManagement": 5e11, "YearlyReturn": 0.0512, "InvestmentManagerFee": "Maks 0.30%",
          "LastUpdate": date.today().isoformat() + "T00:00:00"}
    item = parse_list_item(ok, cfg)
    assert item and item["category"] == "money_market" and item["return_1y_pct"] == pytest.approx(5.12)
    assert item["mgmt_fee_pct"] == 0.3 and item["aum_idr"] == 5e11
    assert parse_list_item({**ok, "AssetUnderManagement": 1e9}, cfg) is None   # too small: no detail call
    assert parse_list_item({**ok, "LastUpdate": "2026-01-01T00:00:00"}, cfg) is None  # stale NAV
    assert parse_list_item({**ok, "Type": 1}, cfg) is None          # equity not in default categories
    assert parse_list_item({**ok, "Currency": 1}, cfg) is None      # USD fund
    assert parse_list_item({**ok, "Id": 0}, cfg) is None            # placeholder row
    assert parse_list_item({**ok, "Currency": 9}, cfg) is None      # unknown code: dropped, not guessed
    eq = _cfg(tmp_path, categories=["equity"])
    assert parse_list_item({**ok, "Type": 0, "Index": True}, eq)["category"] == "equity"  # type: ignore[index]


def test_parse_snapshot() -> None:
    base = {"id": "pasardana:5", "name": "X", "category": "money_market", "currency": "IDR",
            "sharia": False, "inception": None, "source": "pasardana"}
    snap = {"Detail": {"MaxInvestmentManagerFee": "Maks 1,00%", "MaxRedemptionFee": "0%",
                       "MaxSubscriptionFee": "Maks 0,5%", "MinSubNum": 10000},
            "NetAssetValues": _navs(400, 0.00015), "AssetUnderManagements": [{"Date": "2026-12-17", "Value": 2e12}]}
    f = parse_snapshot(base, snap)
    assert f.mgmt_fee_pct == 1.0 and f.red_fee_pct == 0 and f.aum_idr == 2e12 and f.min_sub_idr == 10000
    assert f.return_1y_pct and 5 < f.return_1y_pct < 6 and f.as_of is not None
    short = parse_snapshot(base, {"NetAssetValues": _navs(100, 0.0001),
                                  "Performances": [{"Period": 12, "Return": 0.042}]})
    assert short.return_1y_pct == pytest.approx(4.2)  # site's own 12-month figure (a fraction)
    ph = parse_snapshot(base, {"Detail": {"InvestmentManagerFee": "Maks 0.30%", "RedemptionFee": "Maks. 0,999%",
                                          "MaxRedemptionFee": "0,999%"}, "NetAssetValues": _navs(400, 0.0001)})
    assert ph.mgmt_fee_pct == 0.3 and ph.red_fee_pct is None  # 0,999% is pasardana's "unknown"


def test_client_pages_and_snapshots(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, max_snapshots=2)
    calls: list[str] = []
    page1 = [{"Id": i, "Name": f"F{i}", "Type": 3, "Currency": 0, "IpoDate": (date(2000, 1, 1) + timedelta(days=i)).isoformat()}
             for i in range(100, 0, -1)]
    page2 = [{"Id": 200, "Name": "Young", "Type": 3, "Currency": 0, "IpoDate": "2026-11-01"}]

    async def get_json(path: str) -> Any:
        calls.append(path)
        if "FundSearchResult" in path:
            return page1 if "pageBegin=1&" in path else page2
        return {"NetAssetValues": _navs(400, 0.0002)}

    async def no_sleep(_: float) -> None:
        return None

    async def go() -> list[Fund]:
        async with PasardanaClient(cfg, get_json=get_json, sleep=no_sleep) as c:
            return await c.fetch()
    funds = asyncio.run(go())
    assert [f.name for f in funds] == ["F1", "F2"]  # oldest first
    assert sum("GetSnapshot" in c for c in calls) == 2
    assert not any("fundId=200" in c for c in calls)  # too young: never detailed


def test_client_retries_then_raises(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, http_retries=2)
    n = 0

    async def boom(path: str) -> Any:
        nonlocal n
        n += 1
        raise OSError("down")

    async def no_sleep(_: float) -> None:
        return None

    async def go() -> None:
        async with PasardanaClient(cfg, get_json=boom, sleep=no_sleep) as c:
            await c.fetch()
    with pytest.raises(SourceError):
        asyncio.run(go())
    assert n == 3


# ---- scoring ------------------------------------------------------------------------------
def test_eligibility(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, filters=FundFilter(max_redemption_fee_pct=0.5, exclude_name_regex="dollar"))
    assert eligible(_fund("ok"), cfg, TODAY) is None
    assert eligible(_fund("s", aum_idr=5e9), cfg, TODAY) == "AUM too small"
    assert eligible(_fund("y", history_days=100), cfg, TODAY) == "history too short"
    assert eligible(_fund("r", red_fee_pct=1.0), cfg, TODAY) == "redemption fee too high"
    assert eligible(_fund("Dollar MM"), cfg, TODAY) == "name excluded"
    assert eligible(_fund("old", as_of=TODAY - timedelta(days=30)), cfg, TODAY) == "NAV stale"
    assert eligible(_fund("e", cat="equity"), cfg, TODAY) == "category"
    assert eligible(_fund("n", ret=None), cfg, TODAY) == "no 1y return"


def test_rank_risk_adjusted(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, top_n=2)
    funds = [_fund("steady", ret=5.5), _fund("bumpy", ret=6.0, max_drawdown_pct=-1.0),
             _fund("low", ret=4.0), _fund("bond A", "fixed_income", 8.0, vol_1y_pct=3.0, max_drawdown_pct=-2.0),
             _fund("bond B", "fixed_income", 7.0, vol_1y_pct=1.0, max_drawdown_pct=-0.5)]
    r = rank(funds, [], cfg, TODAY)
    assert [x.fund.name for x in r.funds["money_market"]] == ["steady", "bumpy"]  # 6 - 2*1 = 4 < 5.5
    assert [x.fund.name for x in r.funds["fixed_income"]] == ["bond B", "bond A"]  # 6 vs 4.5
    assert "NAV fell >0.5%" in r.funds["money_market"][1].flags


def test_file_overrides_source_by_name(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    r = rank([_fund("Same", ret=3.0), _fund("same", ret=6.0)], [], cfg, TODAY)
    assert r.funds["money_market"][0].fund.return_1y_pct == 6.0


def test_sbn_status_and_net_coupon(tmp_path: Path) -> None:
    p = tmp_path / "s.csv"
    p.write_text("series,kind,tenor_years,coupon_pct,coupon_type,offer_start,offer_end\n"
                 "OPEN1,SBR,2,7.0,floating,2026-12-10,2026-12-30\n"
                 "SOON,ORI,3,6.8,fixed,2027-01-10,2027-02-05\n"
                 "FAR,ORI,3,6.8,fixed,2027-06-10,2027-07-05\n"
                 "OLDORI,ORI,3,6.9,fixed,2026-07-06,2026-07-30\n"
                 "OLDSBR,SBR,2,6.75,floating,2026-09-28,2026-10-22\n")
    r = rank([], load_sbn_csv(p), _cfg(tmp_path), TODAY)
    got = [(v.offer.series, v.status) for v in r.sbn]
    assert got == [("OPEN1", "open"), ("SOON", "upcoming"), ("OLDORI", "secondary")]
    assert r.sbn[0].net_coupon_pct == pytest.approx(6.3) and r.sbn[0].days == 12


# ---- runner -------------------------------------------------------------------------------
class FakeSink:
    def __init__(self, fail: list[Exception] | None = None) -> None:
        self.sent: list[str] = []
        self.fail = fail or []

    async def send(self, alert: Any, prefix: str) -> None:
        if self.fail:
            raise self.fail.pop(0)
        self.sent.append(alert.detail)


def test_run_once_fetches_caches_and_sends(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)

    async def fetch(_: AdvisorConfig) -> list[Fund]:
        return [_fund("RDPU Alpha", ret=5.6), _fund("RDPT Beta", "fixed_income", 7.2)]
    sink = FakeSink(fail=[TransientSinkError("429", retry_after=0)])
    res = asyncio.run(run_once(cfg, send=True, fetch=fetch, sink=sink, today=TODAY))  # type: ignore[arg-type]
    assert res.sent and "RDPU Alpha" in sink.sent[0] and "never buys" in res.text
    assert json.loads((tmp_path / "cache.json").read_text())["funds"][0]["name"] == "RDPU Alpha"
    off = asyncio.run(run_once(cfg, offline=True, today=TODAY))  # cache only
    assert "RDPT Beta" in off.text


def test_run_once_source_failure_uses_cache_and_notes(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path)
    save_cache(cfg.cache_file, [_fund("Cached MM")], 0.0)  # type: ignore[arg-type]

    async def fetch(_: AdvisorConfig) -> list[Fund]:
        raise SourceError("pasardana refused (403)")
    res = asyncio.run(run_once(cfg, fetch=fetch, today=TODAY, clock=lambda: 30 * 86400.0))
    assert "Cached MM" in res.text and "403" in res.text and "30 days old" in res.text


def test_run_once_permanent_send_failure_reported(tmp_path: Path) -> None:
    cfg = _cfg(tmp_path, sources=[])
    res = asyncio.run(run_once(cfg, send=True, sink=FakeSink([SinkError("bad token")]), today=TODAY))  # type: ignore[arg-type]
    assert not res.sent and "no fund data" in res.text


def test_run_once_without_telegram_env(tmp_path: Path) -> None:
    res = asyncio.run(run_once(_cfg(tmp_path, sources=[]), send=True, env={}, today=TODAY))
    assert not res.sent


def test_cli_advise_offline(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    from fluyt.__main__ import main
    root = Path(__file__).resolve().parents[2]
    cfg = tmp_path / "f.yaml"
    cfg.write_text((root / "config/fluyt.example.yaml").read_text()
                   + f"\nadvisor:\n  cache_file: {tmp_path / 'c.json'}\n  sbn_files: []\n"
                     f"  fund_files: [{root / 'config/reksadana.example.csv'}]\n")
    assert main(["--config", str(cfg), "advise", "--offline"]) == 0
    assert "Contoh Pasar Uang" in capsys.readouterr().out


# ---- isolation: the advisor can never place an order --------------------------------------
def test_advisor_imports_nothing_from_the_order_path() -> None:
    pkg = Path(__file__).resolve().parents[2] / "fluyt/advisor"
    allowed = ("fluyt.advisor", "fluyt.monitoring.alerts", "fluyt.monitoring.sinks")
    for py in pkg.glob("*.py"):
        for node in ast.walk(ast.parse(py.read_text())):
            mods = [a.name for a in node.names] if isinstance(node, ast.Import) else \
                [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            for m in mods:
                if m.startswith("fluyt"):
                    assert m.startswith(allowed), f"{py.name} imports {m}"


def test_trading_code_never_imports_advisor_runner() -> None:
    root = Path(__file__).resolve().parents[2] / "fluyt"
    for py in root.rglob("*.py"):
        if "advisor" in py.parts or py.name == "__main__.py":
            continue
        src = py.read_text()
        assert "advisor.runner" not in src and "advisor.pasardana" not in src, py
