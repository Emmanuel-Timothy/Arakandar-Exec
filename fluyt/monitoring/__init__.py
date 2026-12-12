"""Monitoring and alerts. Off the trading path: producers only put_nowait into queues.

Wiring (see build_monitoring):
    monitor, sink = build_monitoring(app, gate, prices)
    executor = OrderExecutor.from_config(app, gate, broker, prices, gate.kill_switch, sink)
    feed_manager = FeedManager(..., on_event=monitor.on_feed_event)
    sink.start(); monitor.start()
"""
from __future__ import annotations

import os
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

from fluyt.markets import is_open
from fluyt.monitoring.alerts import (
    Alert, AlertManager, AlertSink, Severity, SinkError, TransientSinkError,
)
from fluyt.monitoring.config import MonitoringConfig
from fluyt.monitoring.monitor import Monitor
from fluyt.monitoring.sinks import LogAlertSink, TelegramSink
from fluyt.monitoring.tap import AlertingLogSink

if TYPE_CHECKING:
    from fluyt.config import AppConfig
    from fluyt.execution.protocols import PriceSource
    from fluyt.risk.gate import RiskGate


def build_sinks(cfg: MonitoringConfig, env: Mapping[str, str] | None = None) -> list[AlertSink]:
    env = os.environ if env is None else env
    sinks: list[AlertSink] = []
    for name in dict.fromkeys(cfg.sinks):
        if name == "log":
            sinks.append(LogAlertSink())
        elif name == "telegram":
            sinks.append(TelegramSink.from_env(env, min_severity=Severity.parse(cfg.telegram_min_severity),
                                               timeout_s=cfg.sink_timeout_s))
    if not any(isinstance(s, LogAlertSink) for s in sinks):
        sinks.insert(0, LogAlertSink())  # the log always gets every alert
    return sinks


def market_open_fn(app: AppConfig) -> Callable[[str, float], bool]:
    """symbol, ts -> its trading session is open (fluyt.markets; unknown symbols: always open)."""
    hours = {s: i.hours for s, i in app.instruments.items()}
    grace = app.feeds.market_open_grace_s
    return lambda sym, ts: is_open(hours.get(sym, "24x7"), ts, grace)


def build_monitoring(app: AppConfig, gate: RiskGate, prices: PriceSource, *,
                     feed_health: Callable[[], Mapping[str, Any]] | None = None,
                     env: Mapping[str, str] | None = None, sinks: list[AlertSink] | None = None,
                     clock: Callable[[], float] = time.time) -> tuple[Monitor, AlertingLogSink]:
    """Monitor plus the executor log sink that feeds it. Fails fast at startup if a
    configured sink (e.g. telegram) is missing its env vars."""
    cfg = app.monitoring
    mode = "LIVE" if app.is_live else "PAPER"
    alerts = AlertManager(cfg, build_sinks(cfg, env) if sinks is None else sinks,
                          prefix=f"[Fluyt {mode}]", clock=clock)
    mon = Monitor(cfg, alerts, kill_switch=gate.kill_switch, gate=gate, prices=prices,
                  feed_health=feed_health, max_daily_loss=app.risk.max_daily_loss,
                  flatten_on_daily_loss=app.risk.flatten_on_daily_loss,
                  market_open=market_open_fn(app), clock=clock)
    sink = AlertingLogSink(app.executor.log_path, mon.on_executor_event,
                           app.executor.log_queue_maxsize)
    return mon, sink


__all__ = [
    "Alert", "AlertManager", "AlertSink", "AlertingLogSink", "LogAlertSink", "Monitor",
    "MonitoringConfig", "Severity", "SinkError", "TelegramSink", "TransientSinkError",
    "build_monitoring", "build_sinks",
]
