"""Kill switch: one flag halts all trading. Trips in memory or while a sentinel file exists.

With persist=True an in-memory trip also creates the sentinel file, so the halt survives a crash
or restart: trading resumes only after a person deletes the file (and restarts / resets).
"""
from __future__ import annotations

import logging
import time
from pathlib import Path

log = logging.getLogger(__name__)


class KillSwitch:
    def __init__(self, sentinel: Path | None = None, *, persist: bool = False) -> None:
        self._sentinel = sentinel
        self._persist = persist and sentinel is not None
        self._reason: str | None = None

    def trip(self, reason: str) -> None:
        if self._reason is None:
            self._reason = reason or "tripped"
            if self._persist:
                self._write_sentinel(self._reason)

    def _write_sentinel(self, reason: str) -> None:
        assert self._sentinel is not None
        try:
            if not self._sentinel.exists():
                self._sentinel.parent.mkdir(parents=True, exist_ok=True)
                self._sentinel.write_text(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {reason}\n")
        except OSError as e:  # still tripped in memory; only the restart protection is lost
            log.critical("kill switch tripped but could not write %s: %r", self._sentinel, e)

    @property
    def is_tripped(self) -> bool:
        if self._reason is None and self._sentinel is not None and self._sentinel.exists():
            self._reason = f"sentinel file {self._sentinel}"
        return self._reason is not None

    @property
    def reason(self) -> str | None:
        return self._reason if self.is_tripped else None

    def reset(self) -> None:
        """Manual reset only. Refuses while the sentinel file still exists."""
        if self._sentinel is not None and self._sentinel.exists():
            raise RuntimeError(f"remove {self._sentinel} before resetting the kill switch")
        self._reason = None
