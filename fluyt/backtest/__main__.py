"""CLI.
  python -m fluyt.backtest download --symbols BTCUSD --interval 1h --start 2025-01-01 --end 2025-12-31
  python -m fluyt.backtest run --strategy my.module:MyStrategy --symbols BTCUSD --interval 1h \
      --start 2025-01-01 --end 2025-12-31 [--out results/run1]
Config from --config or FLUYT_CONFIG (default config/fluyt.yaml). FLUYT_MODE is irrelevant: a
backtest never touches a real broker."""
from __future__ import annotations

import argparse
import asyncio
import csv
import importlib
import json
import logging
import sys
from pathlib import Path

from fluyt.backtest.data import load_bars
from fluyt.backtest.download import download, parse_date
from fluyt.backtest.engine import run_backtest_sync, utc
from fluyt.config import load_config
from fluyt.strategy.host import StrategyFactory


def load_strategy(spec: str) -> StrategyFactory:
    """'package.module:Name' -> zero-arg callable returning a Strategy."""
    mod, _, attr = spec.partition(":")
    if not mod or not attr:
        raise SystemExit(f"--strategy must be module:Name, got {spec!r}")
    return getattr(importlib.import_module(mod), attr)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m fluyt.backtest")
    p.add_argument("--config", default=None)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("download", "run"):
        s = sub.add_parser(name)
        s.add_argument("--symbols", required=True, help="comma-separated internal symbols")
        s.add_argument("--interval", default="1h")
        s.add_argument("--start", required=True, type=parse_date)
        s.add_argument("--end", required=True, type=parse_date, help="inclusive UTC day")
        if name == "download":
            s.add_argument("--overwrite", action="store_true")
        else:
            s.add_argument("--strategy", required=True)
            s.add_argument("--out", default=None, help="dir for metrics.json, equity.csv, fills.csv")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    app = load_config(a.config)
    symbols = [s.strip() for s in a.symbols.split(",") if s.strip()]
    if a.cmd == "download":
        summary = asyncio.run(download(app, symbols, a.interval, a.start, a.end, overwrite=a.overwrite))
        for w in summary.written:
            print("wrote", w)
        print(f"cached already: {summary.skipped_cached}; not finished yet (skipped): "
              f"{len(summary.skipped_incomplete_day)}")
        return 0
    data = load_bars(app, symbols, a.interval, a.start, a.end)
    for sym, g in data.gaps.items():
        if g:
            print(f"WARNING {sym}: {g} missing {a.interval} bars in range", file=sys.stderr)
    res = run_backtest_sync(app, load_strategy(a.strategy), data.bars)
    m = res.metrics.to_dict()
    print(json.dumps(m, indent=2))
    if res.halted:
        print(f"RUN ENDED EARLY: {res.halted}", file=sys.stderr)
    if a.out:
        out = Path(a.out)
        out.mkdir(parents=True, exist_ok=True)
        (out / "metrics.json").write_text(json.dumps({**m, "halted": res.halted}, indent=2))
        with (out / "equity.csv").open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(("time", "equity"))
            w.writerows((utc(t), f"{e:.8f}") for t, e in zip(res.equity_ts, res.equity))
        with (out / "fills.csv").open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(("time", "client_order_id", "symbol", "side", "qty", "price", "fee"))
            w.writerows((utc(x.ts), x.client_order_id, x.symbol, x.side.value, x.qty, x.price, x.fee)
                        for x in res.fills)
    return 1 if res.halted else 0


if __name__ == "__main__":
    raise SystemExit(main())
