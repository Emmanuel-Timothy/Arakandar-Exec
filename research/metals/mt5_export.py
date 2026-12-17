"""Export price history and symbol specs from an MT5 DEMO terminal (read-only, places no orders).

Run on the Windows laptop with the MT5 terminal open and logged into the demo account:

  set MT5_DEMO_LOGIN=...  &  set MT5_DEMO_PASSWORD=...  &  set MT5_DEMO_SERVER=...
  pip install -e .[mt5] pandas
  python research/metals/mt5_export.py --out mt5_export --since 2015-01-01

Tip: MT5 only serves as many bars as Tools > Options > Charts > "Max bars in chart" allows; set it
to Unlimited first, and expect brokers to keep only a few years of M1/M5.

Writes, per symbol and timeframe, <out>/<SYMBOL>_<TF>.csv with
  time_ms (bar open, UTC ms), server_time (as the broker shows it), open, high, low, close,
  tick_volume, spread (in price units, the bar's spread at its low point as MT5 records it)
and <out>/symbols.json with contract specs and the broker's swap rates, which the research needs
for realistic costs. Broker names vary (GOLD, XAUUSD.a, ...): pass --map XAUUSD=GOLD, otherwise the
first visible symbol containing the name is used.

Server time: most brokers run their clock at UTC+2 in northern winter and UTC+3 in summer (New York
close = midnight). --utc-offset auto-ny assumes that and checks it against the live tick when the
market is open; give a fixed number of hours (e.g. 0 or 2) if your broker differs.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from fluyt.mt5 import ACCOUNT_DEMO, credentials, last_error, load_module

DEFAULT_SYMBOLS = ("XAUUSD", "XAGUSD", "EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "XTIUSD")
TIMEFRAMES = {"M1": ("TIMEFRAME_M1", 60), "M5": ("TIMEFRAME_M5", 300), "M15": ("TIMEFRAME_M15", 900),
              "H1": ("TIMEFRAME_H1", 3600), "H4": ("TIMEFRAME_H4", 14400), "D1": ("TIMEFRAME_D1", 86400)}
SPEC_FIELDS = ("name", "description", "currency_base", "currency_profit", "digits", "point",
               "trade_contract_size", "volume_min", "volume_step", "volume_max", "spread",
               "spread_float", "swap_mode", "swap_long", "swap_short", "swap_rollover3days",
               "trade_calc_mode", "margin_initial", "trade_stops_level")
CHUNK_BARS = 50_000  # bars per request; MT5 refuses or truncates very large ranges


def us_dst(d: datetime) -> bool:
    """US daylight saving: second Sunday of March 07:00 UTC .. first Sunday of November 06:00 UTC."""
    y = d.year
    mar = datetime(y, 3, 8, 7, tzinfo=UTC)
    start = mar + timedelta(days=(6 - mar.weekday()) % 7)
    nov = datetime(y, 11, 1, 6, tzinfo=UTC)
    end = nov + timedelta(days=(6 - nov.weekday()) % 7)
    return start <= d < end


def server_offset_h(server_ts: int, mode: str) -> float:
    """Hours to subtract from a server timestamp to get UTC."""
    if mode == "auto-ny":
        guess = datetime.fromtimestamp(server_ts - 2 * 3600, UTC)
        return 3.0 if us_dst(guess) else 2.0
    return float(mode)


def check_offset(tick_time: int, now: float, mode: str) -> str | None:
    """Compare the live tick's server time with the wall clock. None if consistent or unknowable
    (market closed: tick older than 10 minutes), else a message."""
    expect = server_offset_h(tick_time, mode)
    diff_h = (tick_time - now) / 3600
    if not -12 <= diff_h <= 14 or abs(diff_h - round(diff_h * 2) / 2) * 3600 > 600:
        return None  # stale tick, cannot tell
    if abs(diff_h - expect) > 0.25:
        return f"server clock looks like UTC{diff_h:+.1f}h but --utc-offset gives {expect:+.1f}h"
    return None


def bar_rows(rates: Iterable[Any], point: float, mode: str) -> list[list[Any]]:
    """MT5 rate records -> CSV rows (UTC ms first)."""
    out: list[list[Any]] = []
    for r in rates:
        st = int(r["time"])
        utc_s = st - int(server_offset_h(st, mode) * 3600)
        out.append([utc_s * 1000, datetime.fromtimestamp(st, UTC).strftime("%Y-%m-%d %H:%M"),
                    float(r["open"]), float(r["high"]), float(r["low"]), float(r["close"]),
                    int(r["tick_volume"]), round(int(r["spread"]) * point, 10)])
    return out


def resolve(mod: Any, name: str, mapping: Mapping[str, str]) -> str | None:
    if name in mapping:
        return mapping[name]
    if mod.symbol_info(name) is not None:
        return name
    cands = sorted((s.name for s in (mod.symbols_get(f"*{name}*") or ())), key=len)
    return cands[0] if cands else None


def export_symbol(mod: Any, sym: str, broker_sym: str, tfs: list[str], since: datetime, until: datetime,
                  out: Path, mode: str) -> dict[str, Any]:
    if not mod.symbol_select(broker_sym, True):
        raise RuntimeError(f"cannot select {broker_sym}: {last_error(mod)}")
    info = mod.symbol_info(broker_sym)
    spec = {f: getattr(info, f, None) for f in SPEC_FIELDS}
    spec["fluyt_symbol"] = sym
    tick = mod.symbol_info_tick(broker_sym)
    if tick is not None:
        warn = check_offset(int(tick.time), time.time(), mode)
        if warn:
            raise RuntimeError(f"{broker_sym}: {warn}; pass --utc-offset <hours>")
    counts = {}
    for tf in tfs:
        const, secs = TIMEFRAMES[tf]
        path = out / f"{sym}_{tf}.csv"
        n = 0
        with path.open("w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["time_ms", "server_time", "open", "high", "low", "close", "tick_volume", "spread"])
            start, seen = since, -1
            while start < until:
                end = min(until, start + timedelta(seconds=secs * CHUNK_BARS))
                rates = None
                for attempt in range(4):
                    rates = mod.copy_rates_range(broker_sym, getattr(mod, const), start, end)
                    if rates is not None:
                        break
                    time.sleep(0.5 * 2 ** attempt)
                if rates is None:
                    raise RuntimeError(f"{broker_sym} {tf} {start:%Y-%m-%d}: {last_error(mod)}")
                rows = [r for r in bar_rows(rates, float(info.point), mode) if r[0] > seen]
                w.writerows(rows)
                if rows:
                    seen = rows[-1][0]
                n += len(rows)
                start = end
        counts[tf] = n
        print(f"{sym} ({broker_sym}) {tf}: {n} bars -> {path}", flush=True)
    spec["bars"] = counts
    return spec


def main(argv: list[str] | None = None, *, module: Any = None, env: Mapping[str, str] = os.environ) -> int:
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--out", default="mt5_export")
    a.add_argument("--symbols", nargs="+", default=list(DEFAULT_SYMBOLS))
    a.add_argument("--timeframes", nargs="+", default=["M5", "H1", "D1"], choices=sorted(TIMEFRAMES))
    a.add_argument("--since", default="2015-01-01")
    a.add_argument("--map", nargs="*", default=[], help="FLUYT=BROKER, e.g. XAUUSD=GOLD")
    a.add_argument("--utc-offset", default="auto-ny")
    o = a.parse_args(argv)
    mapping = dict(m.split("=", 1) for m in o.map)
    since = datetime.fromisoformat(o.since).replace(tzinfo=UTC)
    until = datetime.now(UTC) + timedelta(days=1)
    creds = credentials(env, live=False)  # demo variables only; never the live account
    mod = module or load_module()
    kw: dict[str, Any] = dict(login=creds.login, password=creds.password.get(), server=creds.server,
                              timeout=15_000)
    if creds.terminal_path:
        kw["path"] = creds.terminal_path
    if not mod.initialize(**kw):
        print(f"MT5 initialize failed: {last_error(mod)}", file=sys.stderr)
        return 2
    try:
        acct = mod.account_info()
        if acct is None or int(acct.trade_mode) != ACCOUNT_DEMO:
            print("refusing: the terminal is not logged into a DEMO account", file=sys.stderr)
            return 2
        out = Path(o.out)
        out.mkdir(parents=True, exist_ok=True)
        specs, missing = {}, []
        for sym in o.symbols:
            bs = resolve(mod, sym, mapping)
            if bs is None:
                missing.append(sym)
                print(f"{sym}: no matching broker symbol (use --map {sym}=NAME)", file=sys.stderr)
                continue
            specs[sym] = export_symbol(mod, sym, bs, o.timeframes, since, until, out, o.utc_offset)
        meta = {"exported_at": datetime.now(UTC).isoformat(), "server": creds.server,
                "account_currency": getattr(acct, "currency", None), "margin_mode": getattr(acct, "margin_mode", None),
                "leverage": getattr(acct, "leverage", None), "utc_offset": o.utc_offset, "symbols": specs,
                "missing": missing}
        (out / "symbols.json").write_text(json.dumps(meta, indent=2, default=str))
        print(f"done: {len(specs)} symbols, specs in {out / 'symbols.json'}")
        return 0 if not missing else 1
    finally:
        mod.shutdown()


if __name__ == "__main__":
    raise SystemExit(main())
