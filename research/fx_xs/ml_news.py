"""Can a model trained on past prices + central-bank decisions trade EUR/USD and EUR/GBP? (research only)

  H10_CSV=... RATES_CSV=... python research/fx_xs/ml_news.py   (needs pandas, scikit-learn)

Data: Fed H.10 daily noon prices; central-bank decisions (Fed, ECB, BoE) with rate and change.
Features known at day t: past returns (1/5/21/63d) of both pairs, 21d vol, ECB-Fed and ECB-BoE rate
gaps, rate moves over the last 30/90 days per bank, days since each bank's last decision, and
whether a decision is due in the next 1-2 days (the schedule is public in advance; here taken from
the actual decision dates, which flatters the model a little).
Target: direction of the next day's move. Models: logistic regression and gradient boosting,
walk-forward: retrained each year on all years before it, traded 2014-2026 out of sample.
Trading: daily, long/short/flat (flat when the model is <`conf` sure), costs = half-spread each
side (EURUSD 0.5bp, EURGBP 0.8bp) + swaps (rate gap + 1%/yr markup). Stop loss: a day's loss is
capped at the stop distance (optimistic: daily data cannot see intraday wicks or gaps through the
stop). Leverage multiplies P&L; the account is dead once equity <= 0 (a broker stops it out earlier).
"""
from __future__ import annotations
import os, warnings
import numpy as np, pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import make_pipeline
from common import spot, rates, stats, RATES
warnings.filterwarnings("ignore")

s = spot("2006-01-02")
PAIRS = {"EURUSD": s.EUR, "EURGBP": s.EUR / s.GBP}
HS = {"EURUSD": 0.5e-4, "EURGBP": 0.8e-4}
QUOTE = {"EURUSD": "USD", "EURGBP": "GBP"}
idx = s.index
rt = rates(idx)
dec = pd.read_csv(RATES, parse_dates=["date"])


def features() -> pd.DataFrame:
    f = {}
    for n, p in PAIRS.items():
        lp = np.log(p)
        for L in (1, 5, 21, 63):
            f[f"{n}_r{L}"] = lp.diff(L)
        f[f"{n}_vol21"] = lp.diff().rolling(21).std()
    f["ecb_fed"] = rt.EUR - rt.USD
    f["ecb_boe"] = rt.EUR - rt.GBP
    for c, b in (("USD", "fed"), ("EUR", "ecb"), ("GBP", "boe")):
        f[f"{b}_chg30"] = rt[c] - rt[c].shift(21)
        f[f"{b}_chg90"] = rt[c] - rt[c].shift(63)
        days = pd.DatetimeIndex(sorted(dec[dec.bank == b].date.unique()))
        pos = days.searchsorted(idx, side="right")
        last = np.where(pos > 0, (idx - days[np.maximum(pos - 1, 0)]).days, 999)
        nxt = days.searchsorted(idx, side="left")
        until = np.where(nxt < len(days), (days[np.minimum(nxt, len(days) - 1)] - idx).days, 999)
        f[f"{b}_since"] = np.minimum(last, 120)
        f[f"{b}_due2"] = ((until >= 1) & (until <= 2)).astype(float)
    return pd.DataFrame(f, index=idx)


X = features()


def walk_forward(pair: str, model: str) -> pd.Series:
    """Out-of-sample probability that tomorrow's move is up, 2014-2026."""
    y = (np.log(PAIRS[pair]).diff().shift(-1) > 0).astype(int)
    d = X.join(y.rename("y")).loc["2008-06-01":].dropna()
    d = d.iloc[:-1]
    out = []
    for yr in range(2014, 2027):
        tr, te = d[d.index.year < yr], d[d.index.year == yr]
        if te.empty:
            continue
        m = (make_pipeline(StandardScaler(), LogisticRegression(C=0.1, max_iter=500)) if model == "logit"
             else HistGradientBoostingClassifier(max_depth=3, learning_rate=0.05, max_iter=200, l2_regularization=1.0))
        m.fit(tr.drop(columns="y"), tr.y)
        out.append(pd.Series(m.predict_proba(te.drop(columns="y"))[:, 1], te.index))
    return pd.concat(out)


def trade(pair: str, prob: pd.Series, conf: float, lev: float, stop: float | None) -> pd.Series:
    """Daily equity returns. stop = max price move against the position per day (fraction)."""
    p = PAIRS[pair]
    nxt = (p.shift(-1) / p - 1).reindex(prob.index)            # move from today's close to tomorrow's
    pos = np.where(prob > 0.5 + conf, 1.0, np.where(prob < 0.5 - conf, -1.0, 0.0))
    pos = pd.Series(pos, prob.index)
    mv = pos * nxt
    if stop is not None:
        mv = mv.clip(lower=-stop)
    days = pd.Series(prob.index, prob.index).diff().dt.days.fillna(1).shift(-1).fillna(1)
    gap = (rt.EUR - rt[QUOTE[pair]]).reindex(prob.index)
    swap = pos * gap * days / 365 - pos.abs() * 0.01 * days / 365
    cost = (pos.diff().abs().fillna(pos.abs()) + (pos.abs() if stop is not None else 0) * (mv <= -stop if stop else 0)) * HS[pair]
    r = lev * (mv + swap) - lev * cost
    eq = (1 + r).cumprod()
    dead = eq <= 0
    if dead.any():
        r = r.copy(); first = dead.idxmax(); r.loc[first] = -1 if eq.shift(1).fillna(1).loc[first] > 0 else 0
        r.loc[r.index > first] = 0.0
    return r


def main():
    rows, acc = [], []
    for pair in PAIRS:
        y = (np.log(PAIRS[pair]).diff().shift(-1) > 0).astype(int)
        for model in ("logit", "gbm"):
            prob = walk_forward(pair, model)
            hit = ((prob > 0.5).astype(int) == y.reindex(prob.index)).mean()
            acc.append(dict(pair=pair, model=model, hit_rate=round(hit, 4), days=len(prob)))
            for conf in (0.0, 0.02):
                for lev, stop in ((1, None), (1, 0.005), (1.5, 0.005), (10, 0.005), (100, 0.005), (100, 0.003), (100, 0.001)):
                    r = trade(pair, prob, conf, lev, stop)
                    eq = (1 + r).cumprod()
                    st = stats(r)
                    dead = eq.le(0.0001).idxmax() if eq.le(0.0001).any() else None
                    rows.append(dict(pair=pair, model=model, conf=conf, lev=lev, stop_pct=None if stop is None else stop * 100,
                                     cagr=st["cagr%"], sharpe=st["sharpe"], maxdd=st["maxdd%"],
                                     wiped=str(dead.date()) if dead is not None else "-"))
    print(pd.DataFrame(acc).to_string(index=False))
    print(pd.DataFrame(rows).to_string(index=False))


if __name__ == "__main__":
    main()
