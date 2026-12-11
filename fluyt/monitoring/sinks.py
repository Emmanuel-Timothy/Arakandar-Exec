"""Alert sinks: log (always on) and Telegram (bot token + chat id from env only)."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping

from fluyt.monitoring.alerts import Alert, Severity, SinkError, TransientSinkError

TOKEN_ENV = "FLUYT_TELEGRAM_BOT_TOKEN"
CHAT_ENV = "FLUYT_TELEGRAM_CHAT_ID"
_TG_MAX = 4000  # Telegram hard limit is 4096 chars
_ICON = {Severity.INFO: "ℹ️", Severity.WARNING: "⚠️", Severity.CRITICAL: "🚨"}


def format_alert(a: Alert, prefix: str) -> str:
    icon = "✅" if a.resolved else _ICON[a.severity]
    stamp = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(a.ts))
    lines = [f"{icon} {prefix} {a.severity.name}: {a.title}"]
    if a.detail:
        lines.append(a.detail)
    lines += [f"{k}: {v}" for k, v in a.data.items()]
    lines.append(stamp)
    text = "\n".join(lines)
    return text if len(text) <= _TG_MAX else text[: _TG_MAX - 3] + "..."


class LogAlertSink:
    """Writes alerts through `logging` from a worker thread, so a slow handler never
    blocks the event loop."""

    name = "log"

    def __init__(self, logger: logging.Logger | None = None,
                 min_severity: Severity = Severity.INFO) -> None:
        self._log = logger or logging.getLogger("fluyt.alerts")
        self.min_severity = min_severity

    async def send(self, alert: Alert, prefix: str) -> None:
        level = {Severity.INFO: logging.INFO, Severity.WARNING: logging.WARNING,
                 Severity.CRITICAL: logging.CRITICAL}[alert.severity]
        msg = format_alert(alert, prefix).replace("\n", " | ")
        await asyncio.to_thread(self._log.log, level, "%s", msg)


# (status, body) for one POST; injectable for tests.
Poster = Callable[[str, bytes, float], tuple[int, bytes]]


def _urllib_post(url: str, body: bytes, timeout: float) -> tuple[int, bytes]:
    req = urllib.request.Request(url, body, {"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310 - fixed https host
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


class TelegramSink:
    """Sends via the Telegram Bot API sendMessage. The token never appears in logs, errors
    or repr: every error message is built here without the URL."""

    name = "telegram"

    def __init__(self, token: str, chat_id: str, *, min_severity: Severity = Severity.WARNING,
                 timeout_s: float = 10.0, poster: Poster | None = None) -> None:
        if not token or not chat_id:
            raise ValueError(f"telegram sink needs {TOKEN_ENV} and {CHAT_ENV}")
        self.__token = token
        self._chat_id = chat_id
        self.min_severity = min_severity
        self._timeout = timeout_s
        self._post = poster or _urllib_post

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None, **kw: object) -> TelegramSink:
        env = os.environ if env is None else env
        return cls(env.get(TOKEN_ENV, "").strip(), env.get(CHAT_ENV, "").strip(), **kw)  # type: ignore[arg-type]

    def __repr__(self) -> str:
        return f"TelegramSink(chat_id={self._chat_id!r}, token=***)"

    async def send(self, alert: Alert, prefix: str) -> None:
        body = json.dumps({"chat_id": self._chat_id, "text": format_alert(alert, prefix),
                           "disable_web_page_preview": True}).encode()
        url = f"https://api.telegram.org/bot{self.__token}/sendMessage"
        try:
            status, raw = await asyncio.to_thread(self._post, url, body, self._timeout)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            # str(e) for these never includes the URL; type name only, to be certain.
            raise TransientSinkError(f"telegram network error: {type(e).__name__}") from None
        if status == 200:
            return
        desc, retry_after = self._parse(raw)
        if status == 429 or status >= 500:
            raise TransientSinkError(f"telegram HTTP {status}: {desc}", retry_after)
        raise SinkError(f"telegram HTTP {status}: {desc}")

    def _parse(self, raw: bytes) -> tuple[str, float | None]:
        try:
            j = json.loads(raw)
            desc = str(j.get("description", ""))[:200].replace(self.__token, "***")
            ra = (j.get("parameters") or {}).get("retry_after")
            return desc, float(ra) if ra is not None else None
        except Exception:  # noqa: BLE001
            return "", None
