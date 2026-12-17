"""Leverage / margin-call simulation for EUR/USD and EUR/GBP on Fed H.10 daily closes.
Research only: touches no live, executor or risk-gate code.

Strategy: same trend signal as TrendVolTarget (mean sign of 21/63/252-day returns), but sized at a
fixed multiple of equity instead of vol targeting. Units are set to L x equity whenever the signal
changes and at each month start; between resizes units are held (leverage drifts as P&L moves).
Broker: max account leverage 100x -> margin used = notional / 100. Stop-out when equity < 50% of
margin used (margin level 50%), or equity <= 0. Stop-out is checked at daily closes only and the
position is closed at that close, so real losses can be larger (intraday moves, gaps)."""
from __future__ import annotations
import json, sys
from pathlib import Path
import numpy as np, pandas as pd

SRC = Path(sys.argv[1] if len(sys.argv) > 1 else "/mnt/project-files/data/fred/h10_daily.csv")
OUT = Path(sys.argv[2] if len(sys.argv) > 2 else "/mnt/project-files/backtests/fx_leverage_100x")
HALF_SPREAD = 1.5e-4      # per unit notional traded
MAX_LEV, STOP_OUT = 100.0, 0.50
START = "2003-01-01"

def load() -> dict[str, pd.Series]:
    d = pd.read_csv(SRC, parse_dates=["Date"]).pivot_table(index="Date", columns="Country", values="Exchange rate")
    eur, gbp = d["Euro"].dropna(), d["United Kingdom"].dropna()
    idx = eur.index.intersection(gbp.index)
    return {"EURUSD": (1 / eur).rename("EURUSD"), "EURGBP": (gbp[idx] / eur[idx]).rename("EURGBP")}

def signal(p: pd.Series) -> pd.Series:
    s = sum(np.sign(p / p.shift(n) - 1) for n in (21, 63, 252)) / 3
    return np.sign(s).fillna(0)

def run(p: pd.Series, lev: float, mode: str = "trend", start: str = START, end: str | None = None) -> dict:
    sig = (signal(p) if mode == "trend" else pd.Series(1.0, index=p.index)).shift(1)  # act next day
    p, sig = p[start:end], sig[start:end].to_numpy()
    eq, units, prev_sig, prev_month = 1.0, 0.0, 0.0, None
    peak, mdd, curve, wiped = 1.0, 0.0, [], None
    px = p.to_numpy(); dates = p.index
    for i in range(len(px)):
        if i:
            eq += units * (px[i] - px[i - 1])
        notional = abs(units) * px[i]
        if notional and (eq <= 0 or eq < STOP_OUT * notional / MAX_LEV):
            eq -= notional * HALF_SPREAD
            eq = max(eq, 0.0); wiped = (dates[i].date().isoformat(), eq); units = 0
            peak = max(peak, eq); mdd = max(mdd, 1 - eq / peak)
            curve += [eq] * (len(px) - i); break      # account closed, money left sits idle
        s = sig[i]; m = dates[i].month
        if s != prev_sig or m != prev_month:
            new = s * lev * eq / px[i]
            eq -= abs(new - units) * px[i] * HALF_SPREAD
            units, prev_sig, prev_month = new, s, m
        peak = max(peak, eq); mdd = max(mdd, 1 - eq / peak); curve.append(eq)
    yrs = (dates[-1] - dates[0]).days / 365.25
    final = curve[-1]
    cagr = final ** (1 / yrs) - 1 if final > 0 else -1.0
    return {"lev": lev, "mode": mode, "wiped": wiped, "final_x": round(final, 4), "peak_x": round(peak, 3),
            "cagr": cagr, "max_dd": mdd, "below_5pct": next((dates[j].date().isoformat() for j, v in enumerate(curve) if v < 0.05), None),
            "curve": pd.Series(curve, index=dates[:len(curve)])}

def worst_moves(p: pd.Series) -> dict:
    r = p.pct_change().dropna()[START:]
    worst = r.abs().sort_values(ascending=False).head(10)
    days = [{"date": d.date().isoformat(), "move_pct": round(100 * float(r[d]), 2),
             "pips": int(round(10000 * float(p[d] - p.shift(1)[d]))),
             "pct_equity_100x": int(round(100 * 100 * abs(float(r[d])))),
             "pct_equity_11x": round(100 * 11 * abs(float(r[d])), 1)} for d in worst.index]
    return {"days": days, "n_days_over_1pct": int((r.abs() >= 0.01).sum()), "n_days": int(len(r)),
            "n_days_over_0_5pct": int((r.abs() >= 0.005).sum())}

def big_swings(p: pd.Series, pips: float = 990, windows=(21, 63, 126)) -> dict:
    """Times price moved >= `pips` against a long or a short within a window of N trading days."""
    p = p[START:]; out = {}
    for w in windows:
        hi, lo = p.rolling(w).max(), p.rolling(w).min()
        drop = (hi - p) * 10000      # fall from the window high: hurts a long
        rise = (p - lo) * 10000      # rise from the window low: hurts a short
        hit = (drop >= pips) | (rise >= pips)
        yrs = sorted({d.year for d in hit[hit].index})
        out[f"{w}d"] = {"pct_of_days": round(100 * float(hit.mean()), 1), "years": yrs}
    return out

def episodes(p: pd.Series) -> list[dict]:
    named = [("2008 crisis", "2008-07-01", "2008-11-30"), ("2010 euro debt crisis", "2009-11-25", "2010-06-30"),
             ("2014-15 ECB QE", "2014-05-01", "2015-03-31"), ("2022 energy shock", "2022-02-01", "2022-09-30")]
    res = []
    for name, a, b in named:
        s = p[a:b]
        hi_d, lo_d = s.idxmax(), s.idxmin()
        res.append({"episode": name, "high": round(float(s.max()), 4), "high_date": hi_d.date().isoformat(),
                    "low": round(float(s.min()), 4), "low_date": lo_d.date().isoformat(),
                    "pips": round(10000 * float(s.max() - s.min())), "pct": round(100 * float(s.max() / s.min() - 1), 1)})
    return res

def sweep(p: pd.Series, lev: float, mode: str, years: int = 3) -> dict:
    """Start a fresh account on every month start 2003..2023 and run it for `years` years."""
    starts = pd.date_range(START, "2023-12-01", freq="MS")
    rows = []
    for st in starts:
        r = run(p, lev, mode, st.isoformat(), (st + pd.DateOffset(years=years)).isoformat())
        dead = r["wiped"][0] if r["wiped"] else r["below_5pct"]
        days = (pd.Timestamp(dead) - st).days if dead else None
        rows.append((days, r["final_x"]))
    d = [x for x, _ in rows]; fin = np.array([y for _, y in rows])
    dead_days = sorted(x for x in d if x is not None)
    return {"lev": lev, "mode": mode, "n_starts": len(rows),
            "pct_dead_30d": round(100 * sum(x <= 30 for x in dead_days) / len(rows), 1),
            "pct_dead_1y": round(100 * sum(x <= 365 for x in dead_days) / len(rows), 1),
            "pct_dead_3y": round(100 * len(dead_days) / len(rows), 1),
            "median_days_to_death": int(np.median(dead_days)) if dead_days else None,
            "median_final_x_after_3y": round(float(np.median(fin)), 3),
            "pct_ended_up": round(100 * float((fin > 1).mean()), 1)}

def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    data = load(); report = {}
    for name, p in data.items():
        ref = float(p.iloc[-1]); lev990 = round(ref / 0.0990, 1)   # wiped by a 990-pip adverse move
        rows, curves = [], {}
        for mode in ("trend", "long"):
            for lev in (1, 10, lev990, 30, 100):
                r = run(p, lev, mode); curves[f"{mode}_{lev}x"] = r.pop("curve"); rows.append(r)
        sw = [sweep(p, lev, mode) for mode in ("trend", "long") for lev in (1, 10, lev990, 30, 100)]
        report[name] = {"sweep_3y": sw, "last_price": ref, "lev_990pip": lev990, "runs": rows, "worst_days": worst_moves(p),
                        "990pip_swings": big_swings(p) if name == "EURUSD" else None,
                        "episodes": episodes(p) if name == "EURUSD" else None}
        pd.DataFrame(curves).to_csv(OUT / f"{name}_equity.csv")
    (OUT / "report.json").write_text(json.dumps(report, indent=1, default=str))
    for name, r in report.items():
        print(f"== {name} last {r['last_price']:.4f}  990-pip sizing = {r['lev_990pip']}x")
        for x in r["runs"]:
            w = f"STOP-OUT {x['wiped'][0]} (left {x['wiped'][1]*100:.1f}%)" if x["wiped"] else "no stop-out"
            print(f"  {x['mode']:5} {x['lev']:>5}x  {w:34} final {x['final_x']:.3f}x peak {x['peak_x']}x <5% {x['below_5pct']}  CAGR {x['cagr']*100:6.2f}%  maxDD {x['max_dd']*100:5.1f}%")
        for x in r["sweep_3y"]:
            print(f"  sweep {x['mode']:5} {x['lev']:>5}x dead<=30d {x['pct_dead_30d']:5}% <=1y {x['pct_dead_1y']:5}% <=3y {x['pct_dead_3y']:5}% median days {x['median_days_to_death']} median end {x['median_final_x_after_3y']} up {x['pct_ended_up']}%")
        print("  worst days:", [(d["date"], d["move_pct"], d["pips"]) for d in r["worst_days"]["days"][:6]])
        print("  days >=1%:", r["worst_days"]["n_days_over_1pct"], "of", r["worst_days"]["n_days"], " >=0.5%:", r["worst_days"]["n_days_over_0_5pct"])
        if r["990pip_swings"]: print("  990 swings:", r["990pip_swings"]); print("  episodes:", r["episodes"])

if __name__ == "__main__":
    main()
