"""Durable order journal: the executor's memory across restarts.

ORDER PATH. Append-only JSONL, one fsync per record. The executor writes an `intent` record and
waits for it to reach disk BEFORE the order goes to the broker, so after any crash we know:
  - every client_order_id ever sent (never reused: Binance only dedupes OPEN orders),
  - which orders were in flight with no final answer (reconciled with the broker at startup),
  - every fill and day rollover, so the risk gate's positions and day PnL can be rebuilt.

Records (field `t`):
  intent    {cid, order, ts}          before the broker call
  fill      {cid, fill, order_done}   every fill applied to the risk gate
  done      {cid, status, reason}     final outcome (FILLED / REJECTED / FAILED)
  day       {day, ts, sod_unrealized} risk-gate trading-day rollover
  snapshot  {ids, open, gate}         written by compact(): replaces everything before it

A torn LAST line (crash mid-write) is ignored. Any other unreadable line raises JournalError:
startup is refused rather than trading on a state we cannot read.
Writes are blocking (fsync): call them through asyncio.to_thread, never on the event loop.
"""
from __future__ import annotations

import fcntl
import json
import os
import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

from fluyt.models import AssetClass, Fill, Order, OrderType, Position, Side

MAX_IDS = 200_000  # remembered client_order_ids (oldest dropped at compaction)


class JournalError(RuntimeError):
    """The journal cannot be read or written. Trading must not continue."""


# ---- (de)serialisation ------------------------------------------------------------------------
def _d(x: Decimal | None) -> str | None:
    return None if x is None else str(x)


def order_to_json(o: Order) -> dict[str, Any]:
    return {"cid": o.client_order_id, "symbol": o.symbol, "ac": o.asset_class.value,
            "side": o.side.value, "qty": str(o.qty), "type": o.order_type.value,
            "limit": _d(o.limit_price), "strategy": o.strategy_id, "tick_ts": o.tick_ts,
            "created_ts": o.created_ts, **({"ro": True} if o.reduce_only else {})}


def order_from_json(d: dict[str, Any]) -> Order:
    return Order(d["cid"], d["symbol"], AssetClass(d["ac"]), Side(d["side"]), Decimal(d["qty"]),
                 OrderType(d["type"]), None if d["limit"] is None else Decimal(d["limit"]),
                 d["strategy"], float(d["tick_ts"]), float(d["created_ts"]), bool(d.get("ro", False)))


def fill_to_json(f: Fill) -> dict[str, Any]:
    return {"cid": f.client_order_id, "symbol": f.symbol, "ac": f.asset_class.value,
            "side": f.side.value, "qty": str(f.qty), "price": str(f.price), "fee": str(f.fee),
            "ts": f.ts, "qp": None if f.quote_price is None else str(f.quote_price)}


def fill_from_json(d: dict[str, Any]) -> Fill:
    return Fill(d["cid"], d["symbol"], AssetClass(d["ac"]), Side(d["side"]), Decimal(d["qty"]),
                Decimal(d["price"]), Decimal(d["fee"]), float(d["ts"]),
                None if d.get("qp") is None else Decimal(d["qp"]))


def positions_to_json(ps: dict[str, Position]) -> list[dict[str, Any]]:
    return [{"symbol": p.symbol, "ac": p.asset_class.value, "qty": str(p.qty),
             "avg": str(p.avg_price)} for p in ps.values() if p.qty != 0]


def positions_from_json(rows: list[dict[str, Any]]) -> list[Position]:
    return [Position(r["symbol"], AssetClass(r["ac"]), Decimal(r["qty"]), Decimal(r["avg"]))
            for r in rows]


# ---- loaded state -----------------------------------------------------------------------------
@dataclass(slots=True)
class OpenOrder:
    order: Order
    ts: float  # when the intent was written (just before the broker call)


@dataclass(slots=True)
class JournalState:
    ids: OrderedDict[str, None] = field(default_factory=OrderedDict)
    open: dict[str, OpenOrder] = field(default_factory=dict)
    gate: dict[str, Any] | None = None  # RiskGate.export_state() from the last snapshot
    events: list[dict[str, Any]] = field(default_factory=list)  # fill/day records after it
    last_day: str | None = None


class OrderJournal:
    def __init__(self, path: str | Path, *, fsync: bool = True) -> None:
        self.path = Path(path)
        self._fsync = fsync
        self._lock = threading.Lock()  # writes come from worker threads (asyncio.to_thread)
        self._open: dict[str, OpenOrder] = {}
        self._f: Any = None
        self._lock_fd: int | None = None

    def lock(self) -> None:
        """Exclusive per-file lock held for the process lifetime: two running instances sharing a
        journal would reuse ids and double-count fills, so the second one is refused."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(f"{self.path}.lock", os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise JournalError(f"{self.path} is in use by another running Fluyt") from None
        self._lock_fd = fd

    # ---- startup ----------------------------------------------------------------------------
    def load(self) -> JournalState:
        st = JournalState()
        if not self.path.exists():
            return st
        lines = self.path.read_text(encoding="utf-8").split("\n")
        if lines and lines[-1] == "":
            lines.pop()
        for i, line in enumerate(lines):
            try:
                rec = json.loads(line)
                self._apply(st, rec)
            except (ValueError, KeyError, TypeError) as e:
                if i == len(lines) - 1:  # torn final write from a crash: the record never counted
                    break
                raise JournalError(f"{self.path}: unreadable record on line {i + 1}: {e!r}") from None
        self._open = dict(st.open)
        return st

    @staticmethod
    def _apply(st: JournalState, rec: dict[str, Any]) -> None:
        t = rec["t"]
        if t == "intent":
            o = order_from_json(rec["order"])
            st.ids[o.client_order_id] = None
            st.open[o.client_order_id] = OpenOrder(o, float(rec["ts"]))
            st.events.append(rec)  # replayed into the gate's rate-limit window (note_order)
        elif t == "fill":
            fill_from_json(rec["fill"])  # validate now, not halfway through a replay
            st.events.append(rec)
        elif t == "done":
            st.open.pop(rec["cid"], None)
        elif t == "day":
            st.events.append(rec)
            st.last_day = str(rec["day"])
        elif t == "snapshot":
            st.ids = OrderedDict((c, None) for c in rec["ids"])
            st.open = {d["order"]["cid"]: OpenOrder(order_from_json(d["order"]), float(d["ts"]))
                       for d in rec["open"]}
            st.gate = rec["gate"]
            st.events = []
            st.last_day = rec["gate"].get("day") if rec["gate"] else None
        else:
            raise KeyError(f"unknown record type {t!r}")

    def compact(self, st: JournalState, gate_state: dict[str, Any]) -> None:
        """Atomically replace the file with one snapshot (ids, open orders, rebuilt gate state)."""
        ids = list(st.ids)[-MAX_IDS:]
        rec = {"t": "snapshot", "ids": ids, "gate": gate_state,
               "open": [{"order": order_to_json(o.order), "ts": o.ts} for o in st.open.values()]}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        with self._lock:
            self._close_file()
            with tmp.open("w", encoding="utf-8") as f:
                f.write(json.dumps(rec, separators=(",", ":")) + "\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.path)
            self._fsync_dir()
            self._open = dict(st.open)

    # ---- writes (blocking; call via asyncio.to_thread) ---------------------------------------
    def intent(self, o: Order, ts: float) -> None:
        self._write({"t": "intent", "ts": ts, "order": order_to_json(o)})
        self._open[o.client_order_id] = OpenOrder(o, ts)

    def fill(self, f: Fill, order_done: bool) -> None:
        self._write({"t": "fill", "fill": fill_to_json(f), "order_done": order_done})

    def done(self, cid: str, status: str, reason: str = "") -> None:
        self._write({"t": "done", "cid": cid, "status": status, "reason": reason[:300]})
        self._open.pop(cid, None)

    def day(self, day: str, ts: float, sod_unrealized: Decimal) -> None:
        self._write({"t": "day", "day": day, "ts": ts, "sod_unrealized": str(sod_unrealized)})

    def open_orders(self) -> list[OpenOrder]:
        """Orders sent with no final answer yet (in memory; mirrors the file)."""
        return list(self._open.values())

    def close(self) -> None:
        with self._lock:
            self._close_file()
            if self._lock_fd is not None:
                os.close(self._lock_fd)  # releases the flock
                self._lock_fd = None

    # ---- internals --------------------------------------------------------------------------
    def _write(self, rec: dict[str, Any]) -> None:
        line = json.dumps(rec, separators=(",", ":")) + "\n"
        with self._lock:
            try:
                if self._f is None:
                    self.path.parent.mkdir(parents=True, exist_ok=True)
                    self._f = self.path.open("a", encoding="utf-8")
                self._f.write(line)
                self._f.flush()
                if self._fsync:
                    os.fsync(self._f.fileno())
            except OSError as e:
                self._close_file()
                raise JournalError(f"journal write failed: {e!r}") from None

    def _close_file(self) -> None:
        if self._f is not None:
            try:
                self._f.close()
            except OSError:
                pass
            self._f = None

    def _fsync_dir(self) -> None:
        try:
            fd = os.open(self.path.parent, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)
