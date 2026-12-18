"""Plain-text report (Telegram and terminal)."""
from __future__ import annotations

from datetime import date

from fluyt.advisor.config import AdvisorConfig
from fluyt.advisor.scoring import Ranking

TITLES = {"money_market": "Reksa dana pasar uang", "fixed_income": "Reksa dana pendapatan tetap",
          "balanced": "Reksa dana campuran", "equity": "Reksa dana saham/indeks",
          "protected": "Reksa dana terproteksi", "global": "Reksa dana global"}


def _idr(x: float | None) -> str:
    if x is None:
        return "?"
    if x >= 1e12:
        return f"Rp{x / 1e12:.1f} triliun"
    if x >= 1e9:
        return f"Rp{x / 1e9:.0f} miliar"
    return f"Rp{x:,.0f}".replace(",", ".")


def _pct(x: float | None, nd: int = 2) -> str:
    return "?" if x is None else f"{x:.{nd}f}%"


def render(r: Ranking, cfg: AdvisorConfig, today: date, notes: list[str]) -> str:
    dep_net = cfg.deposit_rate_pct * (1 - cfg.deposit_tax_pct / 100)
    lines = [f"Picks for {today:%d %b %Y} (recommendation only: Fluyt never buys)",
             f"Benchmarks: BI-Rate {cfg.bi_rate_pct:g}%, deposit {cfg.deposit_rate_pct:g}% "
             f"= {dep_net:.2f}% after {cfg.deposit_tax_pct:g}% tax", ""]

    lines.append("SBN ritel (coupon after %g%% tax)" % cfg.sbn_coupon_tax_pct)
    if not r.sbn:
        lines.append("- none open or opening within %d days" % cfg.sbn_upcoming_days)
    for v in r.sbn:
        o = v.offer
        kind = "floating, floor" if o.floating else "fixed"
        when = {"open": f"OPEN, closes in {v.days}d ({o.offer_end:%d %b})",
                "upcoming": f"opens in {v.days}d ({o.offer_start:%d %b})",
                "secondary": "offer closed; secondary market only (yield there depends on price)"}[v.status]
        lines.append(f"- {o.series} {o.tenor_years:g}y {o.coupon_pct:.2f}% {kind} -> "
                     f"{v.net_coupon_pct:.2f}% net; {when}"
                     + (f"; {o.note}" if o.note else ""))
    lines.append("")

    for cat in cfg.categories:
        top = r.funds.get(cat, [])
        lines.append(f"{TITLES[cat]} (top {cfg.top_n}, 1y return after fund fees)")
        if not top:
            lines.append("- no eligible fund")
        for i, x in enumerate(top, 1):
            f = x.fund
            risk = f"vol {_pct(f.vol_1y_pct)}, maxDD {_pct(f.max_drawdown_pct)}"
            fee = f"MI fee {_pct(f.mgmt_fee_pct)}" if f.mgmt_fee_pct is not None else ""
            lines.append(f"{i}. {f.name}{' (syariah)' if f.sharia else ''}: 1y {_pct(f.return_1y_pct)}, "
                         f"{risk}, AUM {_idr(f.aum_idr)}" + (f", {fee}" if fee else ""))
            if x.flags:
                lines.append(f"   ! {'; '.join(x.flags)}")
        lines.append("")

    if r.excluded:
        lines.append("Skipped: " + ", ".join(f"{k} {v}" for k, v in sorted(r.excluded.items())))
    lines += [f"Note: {n}" for n in notes]
    lines.append("Past returns do not guarantee future returns. Read the prospectus (fund fact "
                 "sheet) before buying; reksa dana are not covered by LPS.")
    return "\n".join(lines).strip()
