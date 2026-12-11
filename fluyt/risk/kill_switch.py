"""Kill switch: one flag halts all trading. Trips in memory or while a sentinel file exists."""
from __future__ import annotations

from pathlib import Path


class KillSwitch:
    def __init__(self, sentinel: Path | None = None) -> None:
        self._sentinel = sentinel
        self._reason: str | None = None

    def trip(self, reason: str) -> None:
        if self._reason is None:
            self._reason = reason or "tripped"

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
