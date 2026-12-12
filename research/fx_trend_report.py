"""FX trend research report: runs TrendVolTarget through the real backtest engine (executor + risk
gate + SimBroker) on daily Fed H.10 rates and writes a report.

  python research/fx_trend_report.py [--config config/fluyt.fx-backtest.yaml] [--out DIR]
      [--start 2002-01-01] [--end 2026-12-04]

Needs the 1d cache (python -m fluyt.backtest import-fred ..., see the config header). Sections:
portfolio at three cost levels, each pair alone (with its portfolio risk budget), parameter
neighbours (robustness, NOT selection), sub-periods and calendar years, exposure, and an independent
re-computation outside the engine, also with exact daily JPY->USD conversion.
"""
from __future__ import annotations

import argparse
import csv
import functools
import json
import math
import sys
from collections import defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fluyt.backtest.data import fx_rate, load_bars  # noqa: E402
from fluyt.backtest.download import parse_date  # noqa: E402
from fluyt.backtest.engine import BacktestResult, run_backtest_sync  # noqa: E402
from fluyt.backtest.fred import pair_series, parse_rates, raw_path  # noqa: E402
from fluyt.config import AppConfig, load_config  # noqa: E402
from fluyt.strategies.trend_vol import TrendVolTarget, realized_vol, trend_signal  # noqa: E402
from fluyt.strategy.base import Bar  # noqa: E402

D = Decimal


def day(ts: float) -> date:
    return datetime.fromtimestamp(ts - 1e-6, UTC).date()  # bar closing 00:00 belongs to the day before


def stats(ts: list[float], eq: list[float], ann: int, start_cash: float | None = None) -> dict[str, Any]:
    """Return / CAGR / vol / Sharpe / max DD from a per-bar equity curve (one point per day here)."""
    if len(eq) < 3:
        return {}
    base = start_cash if start_cash is not None else eq[0]
    curve = [base, *eq]
    rets = [b / a - 1 for a, b in zip(curve, curve[1:])]
    m = sum(rets) / len(rets)
    sd = math.sqrt(sum((r - m) ** 2 for r in rets) / (len(rets) - 1))
    years = (ts[-1] - ts[0]) / (365.25 * 86400) or 1e-9
    peak, dd = -math.inf, 0.0
    for e in curve:
        peak = max(peak, e)
        dd = max(dd, (peak - e) / peak)
    total = curve[-1] / base - 1
    return {"return_pct": round(total * 100, 2), "cagr_pct": round(((1 + total) ** (1 / years) - 1) * 100, 2),
            "vol_pct": round(sd * math.sqrt(ann) * 100, 2),
            "sharpe": round(m / sd * math.sqrt(ann), 2) if sd > 0 else None,
            "max_dd_pct": round(dd * 100, 2), "years": round(years, 1)}


def slice_stats(res: BacktestResult, lo: date, hi: date, ann: int) -> dict[str, Any]:
    idx = [i for i, t in enumerate(res.equity_ts) if lo <= day(t) <= hi]
    if len(idx) < 3:
        return {}
    i0 = idx[0]
    prev = res.equity[i0 - 1] if i0 > 0 else float(res.metrics.start_equity)
    return stats([res.equity_ts[i] for i in idx], [res.equity[i] for i in idx], ann, prev)


def exposure(res: BacktestResult, bars: dict[str, list[Bar]]) -> dict[str, float]:
    """Average and max gross notional (USD) over the equity timestamps, from the fills."""
    marks: dict[str, dict[float, Decimal]] = {s: {b.end_ts: b.close for b in bs} for s, bs in bars.items()}
    fills = sorted(res.fills, key=lambda f: f.ts)
    pos: dict[str, Decimal] = defaultdict(lambda: D(0))
    last: dict[str, Decimal] = {}
    j, gross = 0, []
    for t in res.equity_ts:
        while j < len(fills) and fills[j].ts <= t:
            f = fills[j]
            pos[f.symbol] += f.side.sign * f.qty
            j += 1
        for s in marks:
            if t in marks[s]:
                last[s] = marks[s][t]
        gross.append(float(sum(abs(q) * last.get(s, D(0)) for s, q in pos.items())))
    return {"avg_gross_usd": round(sum(gross) / len(gross)), "max_gross_usd": round(max(gross))}


def run(app: AppConfig, bars: dict[str, list[Bar]], slip_bps: str | None = None, **params: Any) -> BacktestResult:
    if slip_bps is not None:
        app = app.model_copy(update={"backtest": app.backtest.model_copy(update={"slippage_bps": D(slip_bps)})})
    syms = params["symbols"]
    res = run_backtest_sync(app, functools.partial(TrendVolTarget, **params), {s: bars[s] for s in syms})
    if res.halted:
        raise SystemExit(f"run ended early: {res.halted}")
    return res


def summary(res: BacktestResult, ann: int, bars: dict[str, list[Bar]] | None = None) -> dict[str, Any]:
    m = res.metrics
    out = {**stats(res.equity_ts, res.equity, ann, float(m.start_equity)),
           "pnl_usd": round(float(m.pnl)), "orders": m.orders, "rejected": m.rejected,
           "rejects": m.rejects_by_reason, "turnover_usd": round(float(m.turnover)),
           "daily_loss_halts": res.daily_loss_halts}
    if bars is not None:
        out.update(exposure(res, bars))
    return out


# ---------------------------------------------------------------- independent re-computation
def recompute(app: AppConfig, params: dict[str, Any], lo: date, hi: date, slip_bps: float,
              exact_jpy: bool) -> tuple[float, int]:
    """Same rules written again without the engine, risk gate, executor or SimBroker (the signal
    and vol helpers are shared). exact_jpy=False mirrors the engine (one fixed JPY rate);
    exact_jpy=True settles each day's P&L, earned in the quote currency, into USD at that day's
    USD/JPY, the way a broker converts P&L. Returns (end equity, orders)."""
    rates = parse_rates(raw_path(app).read_text())
    syms: list[str] = list(params["symbols"])
    px = {s: {d: float(v) for d, v in pair_series(rates, s).items() if lo <= d <= hi} for s in syms}
    usdjpy = {d: float(v) for d, v in pair_series(rates, "USDJPY").items()}
    fixed = {s: float(fx_rate(app, app.instruments[s].quote_ccy)) for s in syms}
    jpy = {s: app.instruments[s].quote_ccy == "JPY" for s in syms}
    cap, mx = float(params["capital"]), float(params["max_notional"])
    per_vol = params["target_vol"] / math.sqrt(len(syms))
    lbs, vw = tuple(params["lookbacks"]), params["vol_window"]
    bpy, buf = params["bars_per_year"], params["rebalance_buffer"]
    slip = slip_bps / 1e4
    dates = sorted(set().union(*(px[s].keys() for s in syms)))
    closes: dict[str, list[Decimal]] = {s: [] for s in syms}
    pos = {s: 0 for s in syms}
    prev: dict[str, float] = {}
    pending: dict[str, int] = {}
    eq = float(app.backtest.initial_cash)
    orders = 0
    for d in dates:
        for s in syms:
            if d not in px[s]:
                continue
            p = px[s][d]
            conv = (1 / usdjpy[d] if jpy[s] else 1.0) if exact_jpy else fixed[s]
            if s in prev:  # mark-to-market since the last price, in USD
                eq += pos[s] * (p - prev[s]) * conv
            prev[s] = p
            if s in pending:  # an order from the previous close fills at today's price
                q = pending.pop(s)
                eq -= abs(q) * p * slip * conv
                pos[s] += q
            closes[s].append(D(repr(p)))
            sig = trend_signal(closes[s], lbs)
            vol = realized_vol(closes[s], vw, bpy)
            if sig is None or vol is None:
                continue
            usd_px = p * fixed[s]  # sizing price: the engine's bar price (fixed rate)
            notional = max(-mx, min(mx, cap * sig * per_vol / vol))
            tgt = int(abs(notional) / usd_px) * (1 if notional >= 0 else -1)
            delta = tgt - pos[s]
            if delta != 0 and abs(delta) > buf * max(abs(tgt), abs(pos[s])):
                pending[s] = delta
                orders += 1
    return eq, orders


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/fluyt.fx-backtest.yaml")
    ap.add_argument("--strategy", default="fx_trend")
    ap.add_argument("--start", type=parse_date, default=parse_date("2002-01-01"))
    ap.add_argument("--end", type=parse_date, default=parse_date("2026-12-04"))
    ap.add_argument("--out", default="results/fx_trend")
    a = ap.parse_args()
    app = load_config(a.config)
    base = dict(app.strategies[a.strategy].params)
    syms = list(base["symbols"])
    ann = app.backtest.annualization_days
    bars = load_bars(app, syms, "1d", a.start, a.end).bars
    first_trade = sorted(bars[syms[0]], key=lambda b: b.end_ts)[max(base["lookbacks"])].end_ts
    rep: dict[str, Any] = {"data": "Fed H.10 noon rates via github.com/datasets/exchange-rates, 1 price/day",
                           "range": [str(a.start), str(a.end)], "first_signal_day": str(day(first_trade)),
                           "params": base, "slippage_bps_base": str(app.backtest.slippage_bps),
                           "jpy_fixed_rate": str(app.backtest.fx_rates.get("JPY"))}

    print("portfolio ...", file=sys.stderr)
    main_res = run(app, bars, **base)
    base_key = f"cost_{app.backtest.slippage_bps}bp"
    rep["portfolio"] = {base_key: summary(main_res, ann, bars)}
    for bps in ("0", "3"):
        rep["portfolio"][f"cost_{bps}bp"] = summary(run(app, bars, bps, **base), ann)
    m = main_res.metrics
    slip = float(app.backtest.slippage_bps)
    rep["portfolio"][base_key]["spread_cost_usd"] = round(float(m.turnover) * slip / 1e4)

    print("per pair ...", file=sys.stderr)
    rep["per_pair"] = {}
    for s in syms:  # same per-pair risk budget as inside the portfolio
        p = {**base, "symbols": [s], "target_vol": base["target_vol"] / math.sqrt(len(syms))}
        rep["per_pair"][s] = summary(run(app, bars, **p), ann)

    print("neighbours ...", file=sys.stderr)
    variants = {"lookbacks 63/252 only": {"lookbacks": [63, 252]},
                "lookbacks 21/63/126": {"lookbacks": [21, 63, 126]},
                "lookbacks 21/63/126/252": {"lookbacks": [21, 63, 126, 252]},
                "vol window 30": {"vol_window": 30}, "vol window 120": {"vol_window": 120},
                "buffer 0 (rebalance daily)": {"rebalance_buffer": 0.0},
                "buffer 0.4": {"rebalance_buffer": 0.4},
                "long only": {"long_only": True}}
    rep["neighbours"] = {k: summary(run(app, bars, **{**base, **v}), ann) for k, v in variants.items()}

    halves = [(date(2003, 1, 1), date(2014, 12, 31)), (date(2015, 1, 1), a.end),
              (date(2020, 1, 1), a.end), (date(2024, 1, 1), a.end)]
    rep["periods"] = {f"{lo}..{hi}": slice_stats(main_res, lo, hi, ann) for lo, hi in halves}
    years = sorted({day(t).year for t in main_res.equity_ts})
    rep["years"] = {y: slice_stats(main_res, date(y, 1, 1), date(y, 12, 31), ann) for y in years}

    print("cross-check ...", file=sys.stderr)
    eq_fixed, n_fixed = recompute(app, base, a.start, a.end, slip, exact_jpy=False)
    eq_exact, _ = recompute(app, base, a.start, a.end, slip, exact_jpy=True)
    rep["cross_check"] = {"engine_end_equity": round(float(m.end_equity), 2), "engine_orders": m.orders,
                          "recompute_end_equity": round(eq_fixed, 2), "recompute_orders": n_fixed,
                          "recompute_exact_jpy_end_equity": round(eq_exact, 2)}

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
    print(json.dumps({k: rep[k] for k in ("portfolio", "per_pair", "periods", "cross_check")}, indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
