"""Re-test the ml_news.py model with REAL intraday stop losses (research only).

  H10_CSV=... RATES_CSV=... HOURLY_DIR=dir python research/fx_xs/ml_stops_intraday.py

Why: on daily closes a stop just caps each day's loss, which makes even a coin flip look like a
winner (Sharpe ~1). Real stops fire on intraday dips that later recover. This replays hourly bars.
Hourly data: <HOURLY_DIR>/<SYM>_<YEAR>.parquet (UTC hour, mid open/high/low/close, mean spread)
built from github.com/FX-Data/FX-Data-<SYM>-DS ticks, EURUSD and GBPUSD 2011-05..2018-06.
EUR/GBP = EURUSD/GBPUSD on hourly closes (no intra-hour extremes: flatters EUR/GBP stops).
Trade: enter at the 17:00 UTC bar close (~ the H.10 noon New York fix the model sees), hold 24h to
the next trading day's 17:00 bar; stop fills at the stop price (or the bar open if it gaps past),
plus half-spread each side and swap. Leverage multiplies P&L; at 100x the broker's 50% margin
stop-out ends the account once a trade loses half the equity.
"""
from __future__ import annotations
import glob, os
import numpy as np, pandas as pd
import ml_news as M
from common import stats

D = os.environ.get("HOURLY_DIR", "data/fx_hourly/")


def hourly(sym: str) -> pd.DataFrame:
    return pd.concat(pd.read_parquet(f) for f in sorted(glob.glob(f"{D}{sym}_20??.parquet"))).sort_index()


def build() -> dict[str, pd.DataFrame]:
    eu, gu = hourly("EURUSD"), hourly("GBPUSD")
    j = eu.join(gu, rsuffix="_g", how="inner")
    eg = pd.DataFrame({"open": j.open / j.open_g, "close": j.close / j.close_g})
    eg["high"] = eg[["open", "close"]].max(1); eg["low"] = eg[["open", "close"]].min(1)
    eg["spread"] = eg.close * 1.6e-4                      # ~1.3 pip retail EUR/GBP full spread
    return {"EURUSD": eu, "EURGBP": eg}


def trades(h: pd.DataFrame, prob: pd.Series, stop: float | None, conf: float = 0.0) -> pd.DataFrame:
    """One trade per signal day: P&L as a fraction of notional."""
    h = h[h.index.hour == 17]
    ent = h.close.copy(); ent.index = ent.index.normalize()
    full = None
    rows = []
    days = [d for d in prob.index if d in ent.index]
    allh = H_ALL
    for a, b in zip(days[:-1], days[1:]):
        p = prob.loc[a]
        side = 1 if p > 0.5 + conf else -1 if p < 0.5 - conf else 0
        if side == 0:
            rows.append((a, 0.0, 0)); continue
        e = ent.loc[a]
        path = allh.loc[a + pd.Timedelta(hours=18): b + pd.Timedelta(hours=17)]
        hs = path.spread.mean() / 2 / e if len(path) else 0.5e-4
        exit_ = path.close.iloc[-1] if len(path) else e
        hit = False
        if stop is not None and len(path):
            lvl = e * (1 - side * stop)
            bad = (path.low <= lvl) if side > 0 else (path.high >= lvl)
            if bad.any():
                k = bad.idxmax(); o = path.open.loc[k]
                exit_ = min(lvl, o) if side > 0 else max(lvl, o)
                hit = True
        rows.append((a, side * (exit_ / e - 1) - 2 * hs, int(hit)))
    return pd.DataFrame(rows, columns=["day", "pnl", "stopped"]).set_index("day")


def equity(t: pd.DataFrame, lev: float) -> tuple[pd.Series, str]:
    r = lev * t.pnl
    eq, out, dead = 1.0, [], "-"
    for d, x in r.items():
        if dead != "-":
            out.append(0.0); continue
        if (lev >= 50 and x <= -0.5) or eq * (1 + x) <= 0:
            out.append(-1.0 if x <= -1 else max(x, -1.0)); dead = str(d.date()); continue
        out.append(x); eq *= 1 + x
    return pd.Series(out, r.index), dead


def main():
    global H_ALL
    data = build()
    rows = []
    rng = np.random.default_rng(1)
    for pair, h in data.items():
        H_ALL = h
        prob = M.walk_forward(pair, "gbm").loc[:"2018-06-28"]
        coin = pd.Series(rng.random(len(prob)), prob.index)
        for name, pr in (("model", prob), ("coin_flip", coin)):
            for stop in (None, 0.001, 0.003, 0.005):
                t = trades(h, pr, stop)
                for lev in (1, 1.5, 10, 100):
                    r, dead = equity(t, lev)
                    st = stats(r)
                    rows.append(dict(pair=pair, signal=name, stop_pct=None if stop is None else stop * 100, lev=lev,
                                     stopped_pct=round(t.stopped.mean() * 100), cagr=st["cagr%"], sharpe=st["sharpe"],
                                     maxdd=st["maxdd%"], wiped=dead))
    df = pd.DataFrame(rows)
    print(df.to_string(index=False))
    df.to_csv(os.environ.get("OUT_CSV", "ml_stops_intraday.csv"), index=False)


if __name__ == "__main__":
    main()
