"""Short-range pullback entries on EURUSD and gold, then fixed-lot risk on a $60 1:100 account.
Research only: no orders, no risk-gate or order-path code.

Strategy (long; short is the mirror): 15m bars. Trend = close above EMA(T) and EMA(T) higher than T/4 bars ago.
Pullback = RSI(14) dipped below `lvl` within the last 8 bars, or price closed below EMA(20) within the last 8 bars;
entry when the bar closes back above EMA(20) (the resume). Stop k x ATR below entry, target R x stop, max hold H bars,
always flat by 20:45 UTC (no overnight hold, no swap). New entries only 07:00-19:00 UTC on weekdays.
Prices: Binance EURUSDT / PAXGUSDT 15m closes (proxies), weekends dropped, causal glitch filter (past data only).
Stops/targets checked on 15m closes and filled at that close plus slippage, so gaps beyond the stop are paid.
Parameters picked on 2020-2022, judged on 2023-2026. Random-entry control uses the same exits."""
from __future__ import annotations
import itertools, json, sys
from pathlib import Path
import numpy as np, pandas as pd

DATA = Path(sys.argv[1] if len(sys.argv) > 1 else "/tmp/lots")
OUT = Path(sys.argv[2] if len(sys.argv) > 2 else "/mnt/project-files/backtests/fx_pullback_100x")
EQUITY, LEVERAGE, STOP_OUT = 60.0, 100.0, 0.50
ASSETS = {"EURUSD": dict(file="EURUSDT_15m.csv", contract=100_000, spread=0.00012, slip=0.00002, lots=[0.01, 0.02, 0.03, 0.05]),
          "XAUUSD": dict(file="PAXGUSDT_15m.csv", contract=100, spread=0.30, slip=0.10, lots=[0.01])}
GRID = dict(T=[100, 200, 400], pb=["rsi30", "rsi40", "ema"], k=[1.0, 1.5, 2.0, 3.0], R=[1.0, 1.5, 2.0, 3.0], H=[8, 16, 32])
SPLIT = "2023-01-01"

def despike(c: pd.Series) -> pd.Series:
    """Causal glitch filter: a close more than 10x the typical 15m move away from the last 4 closes' median
    is replaced by that median. Uses only past data (a centred median would leak the future into signals)."""
    raw = c.to_numpy(); x = raw.copy()
    typ = np.maximum(c.diff().abs().rolling(96, min_periods=20).mean().shift(1).to_numpy(), raw * 2e-4)
    for i in range(4, len(x)):
        m = np.median(raw[i - 4:i])            # median of RAW past closes, so the filter cannot freeze
        if abs(raw[i] - m) > 10 * typ[i]:
            x[i] = m
    return pd.Series(x, index=c.index)

def load(f: str) -> pd.DataFrame:
    d = pd.read_csv(DATA / f)
    c = pd.Series(d["c"].to_numpy(float), index=pd.to_datetime(d["ts"], unit="ms"))
    c = despike(c[c.index.dayofweek < 5])
    df = pd.DataFrame({"c": c})
    df["ema20"] = c.ewm(span=20, adjust=False).mean()
    df["atr"] = c.diff().abs().ewm(span=14, adjust=False).mean() * 1.6   # close-to-close ATR proxy (~true range)
    g = c.diff(); up, dn = g.clip(lower=0).ewm(alpha=1 / 14).mean(), (-g.clip(upper=0)).ewm(alpha=1 / 14).mean()
    df["rsi"] = 100 - 100 / (1 + up / dn.replace(0, np.nan))
    for T in GRID["T"]:
        e = c.ewm(span=T, adjust=False).mean(); df[f"ema{T}"] = e; df[f"slope{T}"] = e - e.shift(T // 4)
    hm = df.index.hour * 60 + df.index.minute
    df["entry_ok"] = (hm >= 7 * 60) & (hm < 19 * 60)
    df["eod"] = (hm >= 20 * 60 + 45) | (df.index.to_series().shift(-1).dt.date != df.index.to_series().dt.date).to_numpy()
    return df

def signals(df: pd.DataFrame, T: int, pb: str) -> np.ndarray:
    c, e20 = df["c"], df["ema20"]
    upt = (c > df[f"ema{T}"]) & (df[f"slope{T}"] > 0); dnt = (c < df[f"ema{T}"]) & (df[f"slope{T}"] < 0)
    if pb == "ema":
        pl, ps = (c < e20).rolling(8).max().astype(bool), (c > e20).rolling(8).max().astype(bool)
    else:
        lv = float(pb[3:]); pl, ps = (df["rsi"] < lv).rolling(8).max().astype(bool), (df["rsi"] > 100 - lv).rolling(8).max().astype(bool)
    resume_l, resume_s = (c > e20) & (c.shift(1) <= e20.shift(1)), (c < e20) & (c.shift(1) >= e20.shift(1))
    s = np.where(upt & pl.shift(1, fill_value=False) & resume_l, 1, np.where(dnt & ps.shift(1, fill_value=False) & resume_s, -1, 0))
    return np.where(df["entry_ok"], s, 0)

def trades(df: pd.DataFrame, sig: np.ndarray, a: dict, k: float, R: float, H: int) -> pd.DataFrame:
    """Non-overlapping trades. pnl in price units per 1 unit, net of spread and stop slippage."""
    c, atr, eod = df["c"].to_numpy(), df["atr"].to_numpy(), df["eod"].to_numpy()
    idx = np.flatnonzero(sig); out = []; free = 0
    for i in idx:
        if i < free or i + 1 >= len(c) or not atr[i] > 0:
            continue
        sd, e, st = sig[i], c[i], max(k * atr[i], 3 * a["spread"])  # never a stop inside ~3 spreads
        j_end = min(i + H, len(c) - 1)
        seg = sd * (c[i + 1:j_end + 1] - e)
        stop_hit, tgt_hit = np.flatnonzero(seg <= -st), np.flatnonzero(seg >= R * st)
        eod_hit = np.flatnonzero(eod[i + 1:j_end + 1])
        cands = [(stop_hit[0], "stop") if len(stop_hit) else None, (tgt_hit[0], "target") if len(tgt_hit) else None,
                 (eod_hit[0], "eod") if len(eod_hit) else None]
        j, why = min([x for x in cands if x] or [(len(seg) - 1, "time")])
        cost = a["spread"] + (a["slip"] if why == "stop" else 0.0)
        pnl = seg[j] - cost
        mae = min(0.0, seg[:j + 1].min())
        out.append((df.index[i], sd, e, st, pnl, mae, why, j + 1, cost)); free = i + 1 + j + 1
    return pd.DataFrame(out, columns=["t", "side", "entry", "stop", "pnl", "mae", "exit", "bars", "cost"])

def stats(t: pd.DataFrame) -> dict:
    if len(t) < 30:
        return dict(n=len(t))
    r = t["pnl"] / t["stop"]
    yrs = max((t["t"].iloc[-1] - t["t"].iloc[0]).days / 365.25, 0.25)
    return dict(n=len(t), per_year=round(len(t) / yrs), win=round(float((t["pnl"] > 0).mean()), 3),
                avg_R=round(float(r.mean()), 3), avg_pnl_bp=round(float((t["pnl"] / t["entry"]).mean() * 1e4), 2),
                gross_bp=round(float(((t["pnl"] + t["cost"]) / t["entry"]).mean() * 1e4), 2),
                gross_R=round(float(((t["pnl"] + t["cost"]) / t["stop"]).mean()), 3))

def random_control(df, a, k, R, H, n_like: int, seed=0) -> pd.DataFrame:
    rng = np.random.default_rng(seed); ok = np.flatnonzero(df["entry_ok"].to_numpy())
    sig = np.zeros(len(df), int); pick = rng.choice(ok, size=min(n_like * 3, len(ok)), replace=False)
    sig[pick] = rng.choice([-1, 1], size=len(pick))
    return trades(df, sig, a, k, R, H)

def lot_risk(t: pd.DataFrame, a: dict, lot: float) -> dict:
    """Run the trade list on a $60 account at a fixed lot from every start day; ruin = equity too low to open the lot
    (below its margin) or margin level hits 50% inside a trade (using the trade's worst point)."""
    units = a["contract"] * lot
    pnl, mae, px, t0 = (t["pnl"] * units).to_numpy(), (t["mae"] * units).to_numpy(), t["entry"].to_numpy(), t["t"].to_numpy()
    margin = units * px / LEVERAGE
    res = {}
    for name, days in (("week", 7), ("month", 30), ("year", 365)):
        ruined, rets = [], []
        starts = np.unique(t["t"].dt.floor("D").to_numpy())
        for s in starts[::2]:
            i = np.searchsorted(t0, s); end = s + np.timedelta64(days, "D")
            if end > t0[-1]:
                break
            eq, dead = EQUITY, False
            while i < len(t0) and t0[i] < end:
                if eq <= margin[i] or eq + mae[i] - a["spread"] * units <= STOP_OUT * margin[i]:
                    dead = True; break
                eq += pnl[i]; i += 1
            ruined.append(dead); rets.append(eq / EQUITY - 1)
        r = np.array(rets)
        res[name] = dict(p_ruin=round(float(np.mean(ruined)), 3), mean_return=round(float(r.mean()), 3),
                         median_return=round(float(np.median(r)), 3), p_profit=round(float((r > 0).mean()), 3))
    return res

def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True); report = {}
    for name, a in ASSETS.items():
        df = load(a["file"]); rows = []; sigs = {}
        for T, pb in itertools.product(GRID["T"], GRID["pb"]):
            sigs[(T, pb)] = signals(df, T, pb)
        for T, pb, k, R, H in itertools.product(*GRID.values()):
            t = trades(df, sigs[(T, pb)], a, k, R, H)
            ins, oos = t[t["t"] < SPLIT], t[t["t"] >= SPLIT]
            rows.append(dict(T=T, pb=pb, k=k, R=R, H=H, ins=stats(ins), oos=stats(oos)))
        g = pd.DataFrame([{**{x: r[x] for x in "T pb k R H".split()}, **{f"is_{m}": r["ins"].get(m) for m in ("n", "avg_R", "avg_pnl_bp", "win")},
                           **{f"oos_{m}": r["oos"].get(m) for m in ("n", "avg_R", "avg_pnl_bp", "win", "per_year")}} for r in rows])
        g.to_csv(OUT / f"{name}_grid.csv", index=False)
        best = g[g["is_n"] >= 100].sort_values("is_avg_R", ascending=False).iloc[0]
        cfg = dict(T=int(best["T"]), pb=best["pb"], k=float(best["k"]), R=float(best["R"]), H=int(best["H"]))
        t = trades(df, sigs[(cfg["T"], cfg["pb"])], a, cfg["k"], cfg["R"], cfg["H"])
        oos = t[t["t"] >= SPLIT]
        ctrl = random_control(df[df.index >= SPLIT], a, cfg["k"], cfg["R"], cfg["H"], len(oos))
        cost_bp = float((a["spread"] / oos["entry"]).mean() * 1e4)
        rep = dict(best_in_sample=cfg, best_is=stats(t[t["t"] < SPLIT]), best_oos=stats(oos), random_oos=stats(ctrl),
                   share_configs_oos_positive=round(float((g["oos_avg_R"] > 0).mean()), 3),
                   oos_avg_R_all_configs_median=round(float(g["oos_avg_R"].median()), 3),
                   spread_bp=round(cost_bp, 2), median_stop_bp=round(float((oos["stop"] / oos["entry"]).median() * 1e4), 1),
                   exits=oos["exit"].value_counts().to_dict(), lots={})
        for lot in a["lots"]:
            units = a["contract"] * lot
            rep["lots"][str(lot)] = dict(median_risk_per_trade_usd=round(float((oos["stop"] * units).median()), 2),
                                         p90_risk_per_trade_usd=round(float((oos["stop"] * units).quantile(.9)), 2),
                                         margin_usd=round(float(units * oos["entry"].iloc[-1] / LEVERAGE), 2),
                                         best_strategy=lot_risk(oos.reset_index(drop=True), a, lot),
                                         random_entries=lot_risk(ctrl.reset_index(drop=True), a, lot))
        report[name] = rep; print(name, json.dumps(rep, default=str))
    (OUT / "report.json").write_text(json.dumps(report, indent=1, default=str))

if __name__ == "__main__":
    main()
