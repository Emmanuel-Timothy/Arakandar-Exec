"""Fixed-lot risk on a small 1:100 account (EURUSD, XAUUSD). Research only: no orders, no risk-gate code.

For every start hour (stepped daily) and both directions, open a fixed lot, hold it for 1 week / 1 month /
1 year, pay spread at entry and swap daily, and stop out when margin level <= 50% (equity <= 0.5 x margin).
Prices: Binance EURUSDT and PAXGUSDT hourly closes (2020-2026) as proxies for EURUSD and gold; weekend hours
dropped (real markets are closed, so Monday opens as a gap); 1-2 hour spikes removed with a 5-hour rolling
median (crypto-pair glitches, not real FX). A check run uses Fed H.10 EURUSD daily closes 2003-2026.
Stop-out is checked on hourly closes, so real fills during fast moves can be worse."""
from __future__ import annotations
import json, sys
from pathlib import Path
import numpy as np, pandas as pd

DATA = Path(sys.argv[1] if len(sys.argv) > 1 else "/tmp/lots")
OUT = Path(sys.argv[2] if len(sys.argv) > 2 else "/mnt/project-files/backtests/fx_lot_sizes_100x")
H10 = Path("/mnt/project-files/data/fred/h10_daily.csv")
EQUITY, LEVERAGE, STOP_OUT, MARGIN_CALL = 60.0, 100.0, 0.50, 1.00
R_USD, R_EUR = 0.04, 0.025  # Fed 4.00%, ECB 2.50% (central_bank_decisions.csv, Oct 2026)
ASSETS = {  # contract size per 1.0 lot, full spread in price units, annual swap (cost +, credit -) per side
    "EURUSD": dict(file="EURUSDT_1h.csv", contract=100_000, spread=0.00012,
                   swap_long=R_USD - R_EUR + 0.01, swap_short=R_EUR - R_USD + 0.01,
                   lots=[0.01, 0.02, 0.03, 0.04, 0.05, 0.1]),
    "XAUUSD": dict(file="PAXGUSDT_1h.csv", contract=100, spread=0.30,
                   swap_long=R_USD + 0.025, swap_short=-R_USD + 0.025,
                   lots=[0.01, 0.02, 0.05, 0.1]),
}
HORIZONS = {"week": 7, "month": 30, "year": 365}

def load(f: str) -> pd.Series:
    d = pd.read_csv(DATA / f)
    p = pd.Series(d["c"].to_numpy(float), index=pd.to_datetime(d["ts"], unit="ms"))
    p = p[p.index.dayofweek < 5]                      # no weekend trading: Monday opens as a gap
    return p.rolling(5, center=True, min_periods=1).median()

def h10_eurusd() -> pd.Series:
    d = pd.read_csv(H10, parse_dates=["Date"])
    e = d[d["Country"] == "Euro"].set_index("Date")["Exchange rate"].dropna()
    return (1 / e)["2003":]

def static(a: dict, lot: float, px: float) -> dict:
    units = a["contract"] * lot
    notional, margin = units * px, units * px / LEVERAGE
    eq0 = EQUITY - units * a["spread"]
    pip = 0.0001 if a["contract"] == 100_000 else 1.0   # EURUSD pip; gold: $1 move
    out = dict(lot=lot, notional_usd=round(notional, 2), margin_usd=round(margin, 2),
               effective_leverage=round(notional / EQUITY, 1), can_open=bool(margin < eq0),
               value_per_pip_usd=round(units * pip, 2), spread_cost_usd=round(units * a["spread"], 2))
    if out["can_open"]:  # adverse move (price units) to hit margin call / stop-out, margin ~ fixed near entry
        for k, lvl in (("margin_call", MARGIN_CALL), ("stop_out", STOP_OUT)):
            mv = (eq0 - lvl * margin) / units
            out[f"{k}_move_pct"] = round(100 * mv / px, 2)
            out[f"{k}_move_pips" if pip < 1 else f"{k}_move_usd"] = round(mv / pip, 1)
    return out

def paths(p: pd.Series, a: dict, lot: float, days: int, step_h: int = 24) -> dict:
    t, px = p.index.to_numpy(), p.to_numpy()
    units = a["contract"] * lot
    ends = np.searchsorted(t, t + np.timedelta64(days, "D"))
    res = {"wiped": [], "margin_call": [], "ret": [], "half": [], "side": []}
    for i in range(0, len(px), step_h):
        j = ends[i]
        if j >= len(px):
            break
        seg, dt = px[i:j + 1], (t[i:j + 1] - t[i]) / np.timedelta64(1, "D")
        for side, sw in ((1, a["swap_long"]), (-1, a["swap_short"])):
            eq = EQUITY - units * a["spread"] + side * units * (seg - seg[0]) - sw * units * seg[0] * dt / 365
            margin = units * seg / LEVERAGE
            hit = np.nonzero(eq <= STOP_OUT * margin)[0]
            mc = np.nonzero(eq <= MARGIN_CALL * margin)[0]
            final = eq[hit[0]] if len(hit) else eq[-1]
            res["wiped"].append(len(hit) > 0); res["margin_call"].append(len(mc) > 0)
            res["half"].append(bool((eq <= EQUITY / 2).any())); res["ret"].append(max(final, 0) / EQUITY - 1)
            res["side"].append(side)
    r, sd, w = np.array(res["ret"]), np.array(res["side"]), np.array(res["wiped"])
    by_side = {k: dict(p_stop_out=round(float(w[sd == v].mean()), 3), mean_return=round(float(r[sd == v].mean()), 3),
                       median_return=round(float(np.median(r[sd == v])), 3)) for k, v in (("long", 1), ("short", -1))}
    return dict(by_side=by_side, n=len(r), p_stop_out=round(float(np.mean(res["wiped"])), 3),
                p_margin_call=round(float(np.mean(res["margin_call"])), 3),
                p_lose_half=round(float(np.mean(res["half"])), 3),
                mean_return=round(float(r.mean()), 3), median_return=round(float(np.median(r)), 3),
                p_profit=round(float((r > 0).mean()), 3))

def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    report: dict = {"equity_usd": EQUITY, "leverage": LEVERAGE, "stop_out_level": STOP_OUT, "assets": {}}
    for name, a in ASSETS.items():
        p = load(a["file"])
        rows = []
        for lot in a["lots"]:
            row = static(a, lot, float(p.iloc[-1]))
            if row["can_open"]:
                row.update({h: paths(p, a, lot, d) for h, d in HORIZONS.items()})
            rows.append(row)
            print(name, json.dumps(row))
        report["assets"][name] = dict(price=float(p.iloc[-1]), start=str(p.index[0].date()), rows=rows,
                                      biggest_daily_move_pct=round(100 * float(p.resample("1D").last().dropna().pct_change().abs().max()), 2))
    h = h10_eurusd()  # long-history check, daily closes, re-uses the hourly code with a 1-step stride
    a = ASSETS["EURUSD"]
    chk = {}
    for lot in [0.01, 0.02, 0.03, 0.05]:
        if static(a, lot, float(h.iloc[-1]))["can_open"]:
            chk[str(lot)] = {k: paths(h, a, lot, d, step_h=1) for k, d in HORIZONS.items()}
    report["h10_check_2003_2026"] = chk
    print("H10", json.dumps(chk))
    (OUT / "report.json").write_text(json.dumps(report, indent=1))

if __name__ == "__main__":
    main()
