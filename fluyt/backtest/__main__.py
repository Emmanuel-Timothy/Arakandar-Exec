"""CLI.
  python -m fluyt.backtest download --symbols BTCUSD --interval 1h --start 2025-01-01 --end 2025-12-31
  python -m fluyt.backtest run --strategy my.module:MyStrategy --symbols BTCUSD --interval 1h \
      --start 2025-01-01 --end 2025-12-31 [--out results/run1]
  python -m fluyt.backtest run --strategy ma_btc --start 2025-01-01 --end 2025-12-31
      (a name from the config's `strategies:` section: its params, interval and symbol are used)
  python -m fluyt.backtest import-fred --symbols EURUSD,USDJPY --start 2000-01-01 --end 2026-12-31 \
      [--source path-or-url] [--refresh]
      (daily Fed H.10 noon rates -> 1d bars; for when OANDA is unreachable. See fluyt.backtest.fred)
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
from fluyt.backtest.fred import import_h10
from fluyt.config import AppConfig, load_config
from fluyt.strategy.host import StrategyFactory


def load_strategy(spec: str, app: AppConfig | None = None) -> StrategyFactory:
    """A `strategies:` name from the config (its params applied), or 'package.module:Name' ->
    zero-arg callable returning a Strategy."""
    if app is not None and spec in app.strategies:
        try:
            return app.strategies[spec].factory()
        except ValueError as e:
            raise SystemExit(str(e)) from None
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
        s.add_argument("--symbols", required=name == "download",
                       help="comma-separated internal symbols (run: default = the strategy's)")
        s.add_argument("--interval", default=None,
                       help="default: the config strategy's interval, else 1h")
        s.add_argument("--start", required=True, type=parse_date)
        s.add_argument("--end", required=True, type=parse_date, help="inclusive UTC day")
        if name == "download":
            s.add_argument("--overwrite", action="store_true")
        else:
            s.add_argument("--strategy", required=True)
            s.add_argument("--out", default=None, help="dir for metrics.json, equity.csv, fills.csv")
    f = sub.add_parser("import-fred", help="daily FX from the Fed H.10 release into the 1d cache")
    f.add_argument("--symbols", required=True)
    f.add_argument("--start", required=True, type=parse_date)
    f.add_argument("--end", required=True, type=parse_date, help="inclusive UTC day")
    f.add_argument("--source", default=None, help="local CSV path or URL (default: datasets/exchange-rates)")
    f.add_argument("--refresh", action="store_true", help="download again even if the raw file is cached")
    f.add_argument("--overwrite", action="store_true")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    app = load_config(a.config)
    if a.cmd == "import-fred":
        syms = [s.strip() for s in a.symbols.split(",") if s.strip()]
        res = asyncio.run(import_h10(app, syms, a.start, a.end, source=a.source, refresh=a.refresh,
                                     overwrite=a.overwrite))
        print("source:", res.source)
        for s in syms:
            print(f"{s}: wrote {res.written[s]} day files; prices {res.first_last[s]}")
        return 0
    scfg = app.strategies.get(getattr(a, "strategy", "") or "")
    a.interval = a.interval or (scfg.interval if scfg else "1h")
    factory = load_strategy(a.strategy, app) if a.cmd == "run" else None
    symbols = [s.strip() for s in (a.symbols or "").split(",") if s.strip()]
    if not symbols and factory is not None:
        symbols = list(factory().symbols)
    if a.cmd == "download":
        summary = asyncio.run(download(app, symbols, a.interval, a.start, a.end, overwrite=a.overwrite))
        for w in summary.written:
            print("wrote", w)
        print(f"cached already: {summary.skipped_cached}; not finished yet (skipped): "
              f"{len(summary.skipped_incomplete_day)}")
        return 0
    if app.backtest.max_volume_participation is not None and any(
            app.instruments[s].venue == "oanda" for s in symbols if s in app.instruments):
        raise SystemExit("OANDA candle volume is a tick count, not traded units: set "
                         "backtest.max_volume_participation: null for forex backtests")
    data = load_bars(app, symbols, a.interval, a.start, a.end)
    for sym, g in data.gaps.items():
        if g:
            print(f"WARNING {sym}: {g} missing {a.interval} bars in range", file=sys.stderr)
    assert factory is not None
    res = run_backtest_sync(app, factory, data.bars)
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
