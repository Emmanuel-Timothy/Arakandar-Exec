"""Replay feed: recorded or simulated top-of-book quotes from a CSV, published through the normal
PriceBook path (spread, jump, FX and staleness checks all apply), so the whole bot runs end to end
with no network: feeds -> strategy -> executor queue -> risk gate -> sim broker -> journal -> alerts.

CSV header: t,symbol,bid,ask   (prices in the venue's quote currency, like the live feed)
  t       any label; consecutive rows with the same t are one time step, published together.
  symbol  internal symbol (instruments key), or venue:VENUE_SYMBOL (e.g. binance:USDCUSDT for an
          FX reference pair that is not an instrument).
Ticks are stamped with the local clock when published (like Binance/OANDA receive time), so the
risk gate's tick-age checks behave as live. Paper + sim broker only (runtime.preflight).

Build a replay file from the backtest kline cache (python -m fluyt.backtest download / import-fred):
  python -m fluyt.replay from-cache --config config/fluyt.yaml --symbols BTCUSD \
      --interval 1h --start 2025-01-01 --end 2025-03-31 --spread-bps 2 --out replay/btc.csv
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import sys
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

from fluyt.feeds.base import Feed, QuoteCallback
from fluyt.feeds.config import ReconnectConfig, ReplayConfig
from fluyt.feeds.events import EventCallback
from fluyt.instruments import Instrument

Step = list[tuple[str, Decimal, Decimal]]  # venue_symbol, bid, ask
HEADER = ("t", "symbol", "bid", "ask")


class ReplayError(ValueError):
    """Unreadable or invalid replay file (refuse to start)."""


def load_replay(path: Path, instruments: Mapping[str, Instrument]) -> dict[str, list[Step]]:
    """venue -> time steps (every venue gets every step, possibly empty, so venues stay in sync)."""
    try:
        f = path.open(newline="")
    except OSError as e:
        raise ReplayError(f"replay file {path}: {e}") from None
    steps: list[dict[str, Step]] = []
    last_t: str | None = None
    with f:
        r = csv.reader(f)
        head = next(r, None)
        if head is None or tuple(h.strip().lower() for h in head[:4]) != HEADER:
            raise ReplayError(f"replay file {path}: header must be {','.join(HEADER)}")
        for n, row in enumerate(r, start=2):
            if not row or not "".join(row).strip():
                continue
            if len(row) < 4:
                raise ReplayError(f"{path}:{n}: expected 4 columns, got {row!r}")
            t, sym, b, a = (x.strip() for x in row[:4])
            if ":" in sym:
                venue, vsym = sym.split(":", 1)
            elif sym in instruments:
                venue, vsym = instruments[sym].venue, instruments[sym].venue_symbol
            else:
                raise ReplayError(f"{path}:{n}: unknown symbol {sym!r} (not in instruments)")
            try:
                bid, ask = Decimal(b), Decimal(a)
            except InvalidOperation:
                raise ReplayError(f"{path}:{n}: bad price {row!r}") from None
            if not (bid.is_finite() and ask.is_finite() and bid > 0 and ask > 0):
                raise ReplayError(f"{path}:{n}: prices must be positive: {row!r}")
            if t != last_t:
                steps.append({})
                last_t = t
            steps[-1].setdefault(venue, []).append((vsym, bid, ask))
    if not steps:
        raise ReplayError(f"replay file {path}: no rows")
    venues = {v for s in steps for v in s}
    return {v: [s.get(v, []) for s in steps] for v in venues}


class ReplayFeed(Feed):
    """One per venue in the file; same name/venue as the live feed it replaces."""

    def __init__(self, venue: str, steps: Sequence[Step], cfg: ReplayConfig, on_quote: QuoteCallback,
                 reconnect: ReconnectConfig, on_event: EventCallback | None = None,
                 clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
        super().__init__(venue, on_quote, reconnect, on_event, clock)
        self.venue = venue
        self.steps = list(steps)
        self.symbols = sorted({vs for st in self.steps for vs, _, _ in st})
        self.cfg = cfg
        self.pos = min(cfg.start_step, len(self.steps))
        self._sleep = sleep
        self.finished = False

    def __repr__(self) -> str:
        return f"ReplayFeed({self.venue}, steps={len(self.steps)}, pos={self.pos})"

    def _publish(self, step: Step) -> None:
        now = self._clock()
        for vs, bid, ask in step:
            self._message()
            self._quote(vs, bid, ask, now)

    async def _session(self) -> None:
        self._connected()
        while not self._stop.is_set():
            if self.pos >= len(self.steps):
                self.finished = True
                if self.cfg.on_end == "stop":
                    await self._stop.wait()
                    return
                if self.cfg.on_end == "loop":
                    self.pos = 0
                    continue
                self._publish(self.steps[-1])  # hold
            else:
                self._publish(self.steps[self.pos])
                self.pos += 1
            await self._sleep(self.cfg.step_s)


# ---- replay file from the backtest kline cache ------------------------------------------------
def from_cache(app_path: str | None, symbols: Sequence[str], interval: str, start: date, end: date,
               spread_bps: Decimal, out: Path) -> int:
    from fluyt.backtest.data import KlineCache, days
    from fluyt.config import load_config
    app = load_config(app_path)
    cache = KlineCache(app.backtest.data_dir)
    half = spread_bps / Decimal(20000)
    rows: list[tuple[int, str, Decimal]] = []
    for sym in symbols:
        ins = app.instruments.get(sym)
        if ins is None:
            raise ReplayError(f"{sym} not in instruments")
        for d in days(start, end):
            ks = cache.read_day(ins.venue, ins.venue_symbol, interval, d)
            if ks is None:
                raise ReplayError(f"no cached {interval} klines for {sym} on {d} "
                                  f"(python -m fluyt.backtest download / import-fred first)")
            rows += [(k.open_ms, sym, k.close) for k in ks]
    rows.sort(key=lambda x: (x[0], x[1]))
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        for t, sym, c in rows:
            w.writerow([t, sym, c * (1 - half), c * (1 + half)])
    return len(rows)


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m fluyt.replay")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("from-cache", help="replay CSV from cached klines (bar close +/- half spread)")
    c.add_argument("--config", default=None)
    c.add_argument("--symbols", required=True, help="comma-separated internal symbols")
    c.add_argument("--interval", required=True)
    c.add_argument("--start", required=True, type=date.fromisoformat)
    c.add_argument("--end", required=True, type=date.fromisoformat)
    c.add_argument("--spread-bps", type=Decimal, default=Decimal(2))
    c.add_argument("--out", required=True, type=Path)
    a = p.parse_args(argv)
    try:
        n = from_cache(a.config, [s.strip() for s in a.symbols.split(",") if s.strip()], a.interval,
                       a.start, a.end, a.spread_bps, a.out)
    except ReplayError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    print(f"wrote {n} rows to {a.out}")
    return 0


