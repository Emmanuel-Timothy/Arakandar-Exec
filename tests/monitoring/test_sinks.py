from __future__ import annotations

import asyncio
import json
import logging
import urllib.error

import pytest

from fluyt.monitoring import (
    Alert, LogAlertSink, MonitoringConfig, Severity, SinkError, TelegramSink, TransientSinkError,
    build_sinks,
)
from fluyt.monitoring.sinks import format_alert

TOKEN = "123456:SECRET-TOKEN-abc"
A = Alert("kill_switch", Severity.CRITICAL, "KILL SWITCH TRIPPED", "Reason: test", 1_800_000_000.0,
          data={"order": "o1"})


class Post:
    def __init__(self, status=200, body=b'{"ok":true}', exc=None):
        self.status, self.body, self.exc = status, body, exc
        self.calls: list[tuple[str, dict]] = []

    def __call__(self, url, body, timeout):
        self.calls.append((url, json.loads(body)))
        if self.exc:
            raise self.exc
        return self.status, self.body


def tg(post, **kw):
    return TelegramSink(TOKEN, "42", poster=post, **kw)


def test_format():
    t = format_alert(A, "[Fluyt PAPER]")
    assert t.startswith("🚨 [Fluyt PAPER] CRITICAL: KILL SWITCH TRIPPED")
    assert "Reason: test" in t and "order: o1" in t and "UTC" in t
    long = format_alert(Alert("k", Severity.INFO, "x", "y" * 10_000, 0.0), "p")
    assert len(long) == 4000 and long.endswith("...")


def test_telegram_sends():
    p = Post()
    asyncio.run(tg(p).send(A, "[Fluyt]"))
    url, body = p.calls[0]
    assert url == f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    assert body["chat_id"] == "42" and "KILL SWITCH" in body["text"]


def test_telegram_429_is_transient_with_retry_after():
    p = Post(429, b'{"ok":false,"description":"Too Many Requests","parameters":{"retry_after":7}}')
    with pytest.raises(TransientSinkError) as e:
        asyncio.run(tg(p).send(A, ""))
    assert e.value.retry_after == 7.0


def test_telegram_5xx_transient_4xx_permanent_and_token_never_leaks():
    with pytest.raises(TransientSinkError):
        asyncio.run(tg(Post(502, b"bad gateway")).send(A, ""))
    body = json.dumps({"ok": False, "description": f"Unauthorized bot{TOKEN}"}).encode()
    with pytest.raises(SinkError) as e:
        asyncio.run(tg(Post(401, body)).send(A, ""))
    assert not isinstance(e.value, TransientSinkError)
    assert TOKEN not in str(e.value) and "401" in str(e.value)


def test_telegram_network_error_is_transient_and_redacted():
    p = Post(exc=urllib.error.URLError(f"https://api.telegram.org/bot{TOKEN}/x refused"))
    with pytest.raises(TransientSinkError) as e:
        asyncio.run(tg(p).send(A, ""))
    assert TOKEN not in str(e.value)
    assert e.value.__cause__ is None and e.value.__suppress_context__


def test_telegram_from_env_and_repr():
    with pytest.raises(ValueError):
        TelegramSink.from_env({})
    s = TelegramSink.from_env({"FLUYT_TELEGRAM_BOT_TOKEN": TOKEN, "FLUYT_TELEGRAM_CHAT_ID": "42"})
    assert TOKEN not in repr(s) and TOKEN not in str(vars(s).get("_token", ""))


def test_log_sink(caplog):
    caplog.set_level(logging.INFO, logger="fluyt.alerts")
    asyncio.run(LogAlertSink().send(A, "[Fluyt]"))
    rec = caplog.records[-1]
    assert rec.levelno == logging.CRITICAL and "KILL SWITCH TRIPPED | Reason: test" in rec.getMessage()


def test_build_sinks():
    env = {"FLUYT_TELEGRAM_BOT_TOKEN": TOKEN, "FLUYT_TELEGRAM_CHAT_ID": "42"}
    sinks = build_sinks(MonitoringConfig(sinks=["telegram"], telegram_min_severity="critical"), env)
    assert [s.name for s in sinks] == ["log", "telegram"]  # log always present
    assert sinks[1].min_severity is Severity.CRITICAL
    with pytest.raises(ValueError):  # fail fast at startup without credentials
        build_sinks(MonitoringConfig(sinks=["log", "telegram"]), {})
