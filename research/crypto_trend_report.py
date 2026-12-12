"""Crypto trend research report: runs TrendEnsemble through the real backtest engine (executor + risk
gate + SimBroker) on Binance daily klines and writes a report.

  python research/crypto_trend_report.py [--config config/fluyt.crypto-backtest.yaml] [--out DIR]
      [--start 2017-08-17] [--end 2026-12-11]

Needs the 1d cache (python -m fluyt.backtest download ..., see the config header). Sections:
buy-and-hold benchmark, portfolio at three cost levels, development (2018-2022) vs holdout
(2023 on), each rule family alone, parameter neighbours (robustness, NOT selection), the same rules
on coins never used to design them, calendar years, exposure, and an independent re-computation of
every order outside the engine.
"""
from __future__ import annotations

import argparse
import csv
import functools
import json
import math
import sys
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from fx_trend_report import day, exposure, slice_stats, stats  # noqa: E402

from fluyt.backtest.data import load_bars  # noqa: E402
from fluyt.backtest.download import parse_date  # noqa: E402
from fluyt.backtest.engine import BacktestResult, run_backtest_sync  # noqa: E402
from fluyt.config import AppConfig, load_config  # noqa: E402
from fluyt.strategies.trend_ensemble import TrendEnsemble  # noqa: E402
from fluyt.strategy.base import Bar  # noqa: E402

D = Decimal
DEV = (date(2018, 1, 1), date(2022, 12, 31))  # rules were chosen on this window
HOLDOUT_START = date(2023, 1, 1)
OTHER_COINS = ("BNBUSD", "XRPUSD", "LTCUSD", "ADAUSD")  # never used to choose rules or parameters


def with_costs(app: AppConfig, fee_bps: str, slip_bps: str) -> AppConfig:
    return app.model_copy(update={"backtest": app.backtest.model_copy(
        update={"fee_bps": D(fee_bps), "slippage_bps": D(slip_bps)})})


def run(app: AppConfig, bars: dict[str, list[Bar]], **params: Any) -> BacktestResult:
    syms = params["symbols"]
    res = run_backtest_sync(app, functools.partial(TrendEnsemble, **params), {s: bars[s] for s in syms})
    if res.halted:
        raise SystemExit(f"run ended early: {res.halted}")
    return res


def summary(res: BacktestResult, ann: int, capital: float, bars: dict[str, list[Bar]] | None = None,
            lo: date | None = None) -> dict[str, Any]:
    m = res.metrics
    idx = [i for i, t in enumerate(res.equity_ts) if lo is None or day(t) >= lo]
    ts, eq = [res.equity_ts[i] for i in idx], [res.equity[i] for i in idx]
    peak, dd_usd = -math.inf, 0.0
    for e in eq:
        peak = max(peak, e)
        dd_usd = max(dd_usd, peak - e)
    out = {**stats(ts, eq, ann, float(m.start_equity)), "pnl_usd": round(float(m.pnl)),
           "max_dd_pct_of_capital": round(dd_usd / capital * 100, 1),
           "orders": m.orders, "rejected": m.rejected, "rejects": m.rejects_by_reason,
           "fees_usd": round(float(m.fees)), "turnover_usd": round(float(m.turnover)),
           "daily_loss_halts": res.daily_loss_halts}
    if bars is not None:
        out.update(exposure(res, bars))
    return out


def buy_and_hold(bars: dict[str, list[Bar]], syms: list[str], start_ts: float, cash: float,
                 ann: int) -> tuple[list[float], list[float], dict[str, Any]]:
    """Equal split of `cash` bought at the first close >= start_ts, held, no costs."""
    closes = {s: {b.end_ts: float(b.close) for b in bars[s]} for s in syms}
    ts = sorted(t for t in set().union(*(c.keys() for c in closes.values())) if t >= start_ts)
    qty = {s: cash / len(syms) / closes[s][ts[0]] for s in syms}
    last = {s: closes[s][ts[0]] for s in syms}
    eq = []
    for t in ts:
        for s in syms:
            last[s] = closes[s].get(t, last[s])
        eq.append(sum(qty[s] * last[s] for s in syms))
    return ts, eq, stats(ts, eq, ann, cash)


# ---------------------------------------------------------------- independent re-computation
def recompute(bars: dict[str, list[Bar]], params: dict[str, Any], fee_bps: float, slip_bps: float,
              cash: float) -> tuple[float, int]:
    """The same rules written again over whole close arrays (no deques, no engine, risk gate,
    executor or SimBroker): an order decided at a close fills at the next bar's open, with
    slippage and fee. Returns (end equity, orders)."""
    syms = list(params["symbols"])
    lbs, vw = list(params["lookbacks"]), params["vol_window"]
    bpy, buf = params["bars_per_year"], params["rebalance_buffer"]
    cap, per_vol = float(params["capital"]), params["target_vol"] / math.sqrt(len(syms))
    mw = params.get("max_weight") or 1 / len(syms)
    lots = {s: float(params["lot"][s]) for s in syms}
    min_n = float(params["min_notional"])
    fee, slip = fee_bps / 1e4, slip_bps / 1e4
    orders, eq_cash = 0, cash
    pos = {s: 0.0 for s in syms}
    last_px: dict[str, float] = {}
    for s in syms:
        bs = sorted(bars[s], key=lambda b: b.end_ts)
        c = [float(b.close) for b in bs]
        state = {n: 0 for n in lbs}
        pending = 0.0
        for i, b in enumerate(bs):
            if pending:
                px = float(b.open) * (1 + slip if pending > 0 else 1 - slip)
                eq_cash -= pending * px + abs(pending) * px * fee
                pos[s] += pending
                pending = 0.0
            for n in lbs:
                if i + 1 >= n and c[i] >= max(c[i + 1 - n:i + 1]):
                    state[n] = 1
                elif i + 1 >= max(2, n // 2) and c[i] <= min(c[i + 1 - max(2, n // 2):i + 1]):
                    state[n] = 0
            if i < max(lbs) or i < vw:
                continue
            mom = sum((c[i] > c[i - n]) - (c[i] < c[i - n]) for n in lbs) / len(lbs)
            ma = sum((c[i] > sum(c[i + 1 - n:i + 1]) / n) - (c[i] < sum(c[i + 1 - n:i + 1]) / n)
                     for n in lbs) / len(lbs)
            sig = max(0.0, (mom + ma + sum(state.values()) / len(lbs)) / 3)
            r = [math.log(c[j] / c[j - 1]) for j in range(i + 1 - vw, i + 1)]
            mu = sum(r) / vw
            vol = math.sqrt(sum((x - mu) ** 2 for x in r) / (vw - 1) * bpy)
            w = min(mw, sig * per_vol / vol)
            tgt = math.floor(cap * w / c[i] / lots[s] + 1e-9) * lots[s]
            delta = tgt - pos[s]
            if abs(delta) < 1e-12 or (tgt > 0 and abs(delta) <= buf * max(tgt, pos[s])):
                continue
            q = math.floor(abs(delta) / lots[s] + 1e-9) * lots[s]
            if delta < 0:
                q = min(q, math.floor(pos[s] / lots[s] + 1e-9) * lots[s])
            if q <= 0 or q * c[i] < min_n or i + 1 >= len(bs):
                continue
            pending = q if delta > 0 else -q
            orders += 1
        last_px[s] = c[-1]
    return eq_cash + sum(pos[s] * last_px[s] for s in syms), orders


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/fluyt.crypto-backtest.yaml")
    ap.add_argument("--strategy", default="crypto_trend")
    ap.add_argument("--start", type=parse_date, default=parse_date("2017-08-17"))
    ap.add_argument("--end", type=parse_date, default=parse_date("2026-12-11"))
    ap.add_argument("--out", default="results/crypto_trend")
    a = ap.parse_args()
    app = load_config(a.config)
    base = dict(app.strategies[a.strategy].params)
    syms = list(base["symbols"])
    ann = app.backtest.annualization_days
    cap = float(base["capital"])
    fee0, slip0 = str(app.backtest.fee_bps), str(app.backtest.slippage_bps)
    bars = load_bars(app, [*syms, *OTHER_COINS], "1d", a.start, a.end).bars
    first_signal = sorted(bars[syms[0]], key=lambda b: b.end_ts)[max(base["lookbacks"])].end_ts
    rep: dict[str, Any] = {"data": "Binance spot daily klines (data-api.binance.vision), USDT = 1 USD",
                           "range": [str(a.start), str(a.end)], "first_signal_day": str(day(first_signal)),
                           "params": base, "costs_base": {"fee_bps": fee0, "slippage_bps": slip0},
                           "sizing": "fixed capital, no compounding"}

    print("benchmark + portfolio ...", file=sys.stderr)
    _, _, rep["buy_and_hold_50_50"] = buy_and_hold(bars, syms, first_signal, cap, ann)
    main_res = run(app, bars, **base)
    rep["portfolio"] = {f"fee {fee0}bp + slip {slip0}bp": summary(main_res, ann, cap, bars)}
    for fee, slip in (("10", "20"), ("20", "30")):
        rep["portfolio"][f"fee {fee}bp + slip {slip}bp"] = summary(
            run(with_costs(app, fee, slip), bars, **base), ann, cap)

    rep["walk_forward"] = {
        "development 2018-2022 (rules chosen here)": slice_stats(main_res, *DEV, ann),
        "holdout 2023-on (not used to choose)": slice_stats(main_res, HOLDOUT_START, a.end, ann),
    }
    ts_bh, eq_bh, _ = buy_and_hold(bars, syms, first_signal, cap, ann)
    for name, (lo, hi) in {"buy_and_hold 2018-2022": DEV, "buy_and_hold 2023-on": (HOLDOUT_START, a.end)}.items():
        idx = [i for i, t in enumerate(ts_bh) if lo <= day(t) <= hi]
        prev = eq_bh[idx[0] - 1] if idx[0] > 0 else cap
        rep["walk_forward"][name] = stats([ts_bh[i] for i in idx], [eq_bh[i] for i in idx], ann, prev)

    print("rule families ...", file=sys.stderr)
    rep["rules_alone"] = {r: summary(run(app, bars, **{**base, "rules": [r]}), ann, cap)
                          for r in ("momentum", "sma", "breakout")}

    print("neighbours ...", file=sys.stderr)
    variants = {"lookbacks 10/20/40/80/160": {"lookbacks": [10, 20, 40, 80, 160]},
                "lookbacks 50/100/200/365": {"lookbacks": [50, 100, 200, 365]},
                "lookbacks 20/50/100": {"lookbacks": [20, 50, 100]},
                "vol window 30": {"vol_window": 30}, "vol window 120": {"vol_window": 120},
                "target vol 0.3": {"target_vol": 0.3}, "target vol 0.8": {"target_vol": 0.8},
                "buffer 0 (rebalance daily)": {"rebalance_buffer": 0.0},
                "buffer 0.4": {"rebalance_buffer": 0.4}}
    rep["neighbours"] = {k: summary(run(app, bars, **{**base, **v}), ann, cap) for k, v in variants.items()}

    print("other coins ...", file=sys.stderr)
    rep["other_coins"] = {}
    for s in OTHER_COINS:  # same rules, each coin alone with one coin's risk budget
        p = {**base, "symbols": [s], "target_vol": base["target_vol"] / math.sqrt(len(syms)),
             "max_weight": 1.0, "lot": {s: "0.0001"}}
        start = sorted(bars[s], key=lambda b: b.end_ts)[max(base["lookbacks"])].end_ts
        res = run(app, bars, **p)
        rep["other_coins"][s] = {"trend": summary(res, ann, cap, lo=day(start)),
                                 "buy_and_hold": buy_and_hold(bars, [s], start, cap, ann)[2]}

    years = sorted({day(t).year for t in main_res.equity_ts if t >= first_signal})
    rep["years"] = {}
    for y in years:
        idx = [i for i, t in enumerate(ts_bh) if day(t).year == y]
        prev = eq_bh[idx[0] - 1] if idx[0] > 0 else cap
        rep["years"][y] = {"strategy": slice_stats(main_res, date(y, 1, 1), date(y, 12, 31), ann),
                           "buy_and_hold_return_pct": stats([ts_bh[i] for i in idx], [eq_bh[i] for i in idx],
                                                            ann, prev).get("return_pct")}

    print("cross-check ...", file=sys.stderr)
    eq_r, n_r = recompute(bars, base, float(fee0), float(slip0), float(app.backtest.initial_cash))
    m = main_res.metrics
    rep["cross_check"] = {"engine_end_equity": round(float(m.end_equity), 2), "engine_orders": m.orders,
                          "recompute_end_equity": round(eq_r, 2), "recompute_orders": n_r}

    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "report.json").write_text(json.dumps(rep, indent=2, default=str))
    with (out / "equity.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(("day", "equity"))
        w.writerows((day(t).isoformat(), f"{e:.2f}") for t, e in zip(main_res.equity_ts, main_res.equity))
    with (out / "fills.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(("time", "client_order_id", "symbol", "side", "qty", "price_usd", "fee"))
        w.writerows((datetime.fromtimestamp(x.ts, UTC).isoformat(), x.client_order_id, x.symbol,
                     x.side.value, x.qty, f"{x.price:.6f}", x.fee) for x in main_res.fills)
    print(json.dumps(rep, indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
