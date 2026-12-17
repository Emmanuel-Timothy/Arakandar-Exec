"""Is the bot safe on a 100x broker account? Backtests of the guards added with risk.leverage.
Research only: writes a report, changes no live settings.

  python research/leverage/safe_leverage_report.py [--h10 data/fred/h10_daily.csv] [--out DIR]
      [--config config/fluyt.fx-backtest.yaml]

Part A, same model as research/leverage/fx_leverage_sim.py (EUR/USD and EUR/GBP, Fed H.10 daily
closes, 100x broker margin, stop-out at 50% margin level, 1.5 bp half spread, compounding equity),
so the guarded bot sits in the same tables as the 100x and "990 pips" (~11x) runs:
  guarded  = same trend signal; size = min(risk x equity / stop distance, 1.5 x equity);
             stop 3 x daily vol from entry, trailed; exit at the first daily CLOSE beyond the stop
             (so a gap past the stop is paid in full); no re-entry in the same direction for 20 days
             unless the signal flips.
Part B runs the real code (strategy -> executor -> RiskGate with risk.leverage -> SimBroker) on the
5-pair FX trend portfolio of PR #14 and reports effective leverage and the margin level a 100x
broker would show.
"""
from __future__ import annotations

import argparse
import functools
import json
import math
import sys
from collections import defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import fx_leverage_sim as base  # noqa: E402

HS, MAX_LEV, STOP_OUT = base.HALF_SPREAD, base.MAX_LEV, base.STOP_OUT
EPISODES = [("2008 crisis", "2008-07-15", "2008-12-31"), ("2010 euro debt crisis", "2009-12-01", "2010-06-30"),
            ("2014-15 ECB money printing", "2014-05-06", "2015-03-31"), ("2022 energy shock", "2022-02-10", "2022-09-30")]


# ---------------------------------------------------------------- Part A: simple daily model
def run_guarded(p: pd.Series, risk: float, k: float = 3.0, cap: float = 1.5, reentry: int = 20,
                start: str = base.START, end: str | None = None) -> dict[str, Any]:
    sig_all = base.signal(p).shift(1)
    vol_all = np.log(p).diff().rolling(60).std().shift(1)
    p = p[start:end]
    sig, vol, px, dates = sig_all[start:end].to_numpy(), vol_all[start:end].to_numpy(), p.to_numpy(), p.index
    eq, units, stop = 1.0, 0.0, 0.0
    stopped: tuple[int, int] | None = None
    peak, mdd, worst_day, max_lev, min_ml, n_stops = 1.0, 0.0, 0.0, 0.0, math.inf, 0
    curve, wiped = [], None
    for i in range(len(px)):
        if i:
            prev = eq
            eq += units * (px[i] - px[i - 1])
            worst_day = min(worst_day, eq / prev - 1)
        notional = abs(units) * px[i]
        if notional:
            max_lev = max(max_lev, notional / eq if eq > 0 else math.inf)
            min_ml = min(min_ml, eq / (notional / MAX_LEV))
            if eq <= 0 or eq < STOP_OUT * notional / MAX_LEV:  # broker stop-out (never expected)
                eq = max(eq - notional * HS, 0.0)
                wiped = (dates[i].date().isoformat(), eq)
                curve += [eq] * (len(px) - i)
                break
        d_pos = int(np.sign(units))
        if d_pos and ((d_pos > 0 and px[i] <= stop) or (d_pos < 0 and px[i] >= stop)):
            eq -= notional * HS
            units, d_pos, stopped, n_stops = 0.0, 0, (d_pos, i), n_stops + 1
        s = 0 if np.isnan(sig[i]) or np.isnan(vol[i]) else int(sig[i])
        if stopped is not None:
            if s == stopped[0] and i - stopped[1] < reentry:
                s = 0
            else:
                stopped = None
        dist = k * vol[i] * px[i] if not np.isnan(vol[i]) else 0.0
        if s != d_pos:
            new = 0.0 if s == 0 else s * min(risk * eq / dist, cap * eq / px[i])
            eq -= abs(new - units) * px[i] * HS
            units, stop = new, px[i] - s * dist
        elif d_pos:
            stop = max(stop, px[i] - dist) if d_pos > 0 else min(stop, px[i] + dist)
        peak = max(peak, eq)
        mdd = max(mdd, 1 - eq / peak)
        curve.append(eq)
    yrs = (dates[-1] - dates[0]).days / 365.25
    final = curve[-1]
    return {"risk": risk, "wiped": wiped, "final_x": round(final, 4), "cagr": final ** (1 / yrs) - 1 if final > 0 else -1.0,
            "max_dd": mdd, "worst_day": worst_day, "max_eff_lev": max_lev,
            "min_margin_level_pct": None if min_ml == math.inf else 100 * min_ml, "stops": n_stops,
            "below_5pct": next((dates[j].date().isoformat() for j, v in enumerate(curve) if v < 0.05), None),
            "curve": pd.Series(curve, index=dates[:len(curve)])}


def run_plain(p: pd.Series, lev: float, start: str = base.START, end: str | None = None) -> dict[str, Any]:
    """The earlier simulation (fixed L x equity, no stop), plus worst day and min margin level."""
    r = base.run(p, lev, "trend", start, end)
    c = r["curve"]
    r["worst_day"] = float((c / c.shift(1) - 1).min())
    r["max_eff_lev"] = lev
    return r


def sweep(fn: Callable[..., dict[str, Any]], years: int = 3) -> dict[str, Any]:
    rows = []
    for st in pd.date_range(base.START, "2023-12-01", freq="MS"):
        r = fn(start=st.isoformat(), end=(st + pd.DateOffset(years=years)).isoformat())
        dead = r["wiped"][0] if r["wiped"] else r["below_5pct"]
        rows.append(((pd.Timestamp(dead) - st).days if dead else None, r["final_x"], r["max_dd"]))
    dead_days = sorted(x for x, _, _ in rows if x is not None)
    fin = np.array([y for _, y, _ in rows])
    dd = np.array([z for _, _, z in rows])
    n = len(rows)
    return {"n_starts": n, "pct_dead_30d": round(100 * sum(x <= 30 for x in dead_days) / n, 1),
            "pct_dead_1y": round(100 * sum(x <= 365 for x in dead_days) / n, 1),
            "pct_dead_3y": round(100 * len(dead_days) / n, 1),
            "median_final_x": round(float(np.median(fin)), 3), "worst_final_x": round(float(fin.min()), 3),
            "pct_ended_up": round(100 * float((fin > 1).mean()), 1),
            "median_max_dd_pct": round(100 * float(np.median(dd)), 1), "worst_max_dd_pct": round(100 * float(dd.max()), 1)}


def episode(fn: Callable[..., dict[str, Any]], a: str, b: str) -> dict[str, Any]:
    r = fn(start=a, end=b)
    return {"final_pct": round(100 * (r["final_x"] - 1), 1), "max_dd_pct": round(100 * r["max_dd"], 1),
            "wiped": r["wiped"][0] if r["wiped"] else None}


def part_a(h10: Path, out: Path) -> dict[str, Any]:
    base.SRC = h10
    data = base.load()
    res: dict[str, Any] = {}
    for name, p in data.items():
        lev990 = round(float(p.iloc[-1]) / 0.0990, 1)
        configs: dict[str, Callable[..., dict[str, Any]]] = {
            "100x (no guards)": functools.partial(run_plain, p, 100.0),
            f"{lev990}x ('990 pips', no guards)": functools.partial(run_plain, p, lev990),
            "1.5x fixed (cap only, no stop)": functools.partial(run_plain, p, 1.5),
            "guarded 0.5% risk": functools.partial(run_guarded, p, 0.005),
            "guarded 1% risk": functools.partial(run_guarded, p, 0.01),
        }
        rows, curves = {}, {}
        for label, fn in configs.items():
            r = fn()
            curves[label] = r.pop("curve")
            r["sweep_3y"] = sweep(fn)
            r["episodes"] = {e: episode(fn, a, b) for e, a, b in EPISODES} if name == "EURUSD" else None
            rows[label] = r
        res[name] = rows
        pd.DataFrame(curves).to_csv(out / f"{name}_equity.csv")
    return res


# ---------------------------------------------------------------- Part B: the real code
def day_of(ts: float) -> date:
    return datetime.fromtimestamp(ts - 1e-6, UTC).date()


def part_b(config: Path, out: Path) -> dict[str, Any]:
    from fluyt.backtest.data import load_bars
    from fluyt.backtest.engine import run_backtest_sync
    from fluyt.config import LeverageConfig, load_config
    from fluyt.strategies.trend_vol import TrendVolTarget

    app = load_config(config)
    params = dict(app.strategies["fx_trend"].params)
    syms = list(params["symbols"])
    bars = load_bars(app, syms, "1d", date(2002, 1, 1), date(2026, 12, 4)).bars
    closes = {s: {b.end_ts: float(b.close) for b in bars[s]} for s in syms}
    cash = float(app.backtest.initial_cash)
    lev_cfg = {"capital": app.backtest.initial_cash, "max_effective_leverage": Decimal("1.5")}
    variants = {
        "PR #14 as merged (10% vol target, no cap)": ({}, None),
        "+ 1.5x effective-leverage cap": ({}, lev_cfg),
        "0.5% risk per trade + stop + 1.5x cap": ({"risk_per_trade": 0.005, "stop_vol_mult": 3.0}, lev_cfg),
        "1% risk per trade + stop + 1.5x cap": ({"risk_per_trade": 0.01, "stop_vol_mult": 3.0}, lev_cfg),
    }
    res: dict[str, Any] = {}
    for label, (extra, lev) in variants.items():
        a = app.model_copy(update={"risk": app.risk.model_copy(
            update={"leverage": None if lev is None else LeverageConfig(**lev)})})
        r = run_backtest_sync(a, functools.partial(TrendVolTarget, **{**params, **extra}), {s: bars[s] for s in syms})
        # effective leverage and 100x margin level at each daily equity point
        fills = sorted(r.fills, key=lambda f: f.ts)
        pos: dict[str, float] = defaultdict(float)
        last: dict[str, float] = {}
        fi, levs, eqs, worst, prev = 0, [], [], 0.0, cash
        for ts, eq in zip(r.equity_ts, r.equity):
            while fi < len(fills) and fills[fi].ts <= ts:
                f = fills[fi]
                pos[f.symbol] += float(f.qty) * f.side.sign
                fi += 1
            for s in syms:
                if ts in closes[s]:
                    last[s] = closes[s][ts]
            gross = sum(abs(q) * last.get(s, 0.0) for s, q in pos.items())
            levs.append(gross / eq if eq > 0 else math.inf)
            eqs.append(eq)
            worst = min(worst, eq / prev - 1)
            prev = eq
        lv = np.array(levs)
        eqa = np.array(eqs)
        ep = {}
        for name, a0, b0 in EPISODES:
            sel = [i for i, t in enumerate(r.equity_ts) if a0 <= day_of(t).isoformat() <= b0]
            seg = eqa[sel[0] - 1: sel[-1] + 1] if sel and sel[0] > 0 else eqa[sel]
            ep[name] = {"change_pct": round(100 * (seg[-1] / seg[0] - 1), 1),
                        "max_dd_pct": round(100 * float((1 - seg / np.maximum.accumulate(seg)).max()), 1)}
        m = r.metrics
        yrs = (r.equity_ts[-1] - r.equity_ts[0]) / (365.25 * 86400)
        res[label] = {"cagr_pct": round(100 * ((eqa[-1] / cash) ** (1 / yrs) - 1), 2), "sharpe": round(m.sharpe or 0, 2),
                      "max_dd_pct": round(m.max_drawdown_pct, 1), "worst_day_pct": round(100 * worst, 2),
                      "avg_eff_lev": round(float(lv[lv > 0].mean()), 2) if (lv > 0).any() else 0.0,
                      "p99_eff_lev": round(float(np.percentile(lv, 99)), 2), "max_eff_lev": round(float(lv.max()), 2),
                      "min_margin_level_pct_at_100x": round(float(100 * 100 / lv[lv > 0].max())) if (lv > 0).any() else None,
                      "rejects": dict(m.rejects_by_reason), "episodes": ep, "halted": r.halted}
    return res


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--h10", default="/mnt/project-files/data/fred/h10_daily.csv")
    ap.add_argument("--config", default=str(ROOT / "config/fluyt.fx-backtest.yaml"))
    ap.add_argument("--out", default="/mnt/project-files/backtests/fx_safe_leverage")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    rep = {"part_a_simple_model": part_a(Path(a.h10), out), "part_b_real_code_5_pairs": part_b(Path(a.config), out)}
    (out / "report.json").write_text(json.dumps(rep, indent=1, default=str))
    for pair, rows in rep["part_a_simple_model"].items():
        print(f"== {pair}")
        for k, r in rows.items():
            sw = r["sweep_3y"]
            print(f"  {k:36} wiped={r['wiped']} final={r['final_x']} cagr={100*r['cagr']:.2f}% dd={100*r['max_dd']:.1f}% "
                  f"worstday={100*r['worst_day']:.2f}% maxlev={r['max_eff_lev']:.2f} | 3y dead={sw['pct_dead_3y']}% "
                  f"median={sw['median_final_x']} worst={sw['worst_final_x']} up={sw['pct_ended_up']}% worstDD={sw['worst_max_dd_pct']}%")
            if r["episodes"]:
                print("     ", {e: (v["final_pct"], v["max_dd_pct"], v["wiped"]) for e, v in r["episodes"].items()})
    print("== 5-pair portfolio, real code")
    for k, r in rep["part_b_real_code_5_pairs"].items():
        print(f"  {k:44} {json.dumps(r)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
