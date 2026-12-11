"""Order execution: the ONLY code path that places orders."""
from fluyt.execution.broker import Broker, BrokerError, BrokerOrderNotFound, TransientBrokerError
from fluyt.execution.config import ExecutorConfig
from fluyt.execution.executor import ExecStatus, ExecutionReport, OrderExecutor
from fluyt.execution.logsink import LogSink
from fluyt.execution.paper import PaperBroker
from fluyt.execution.protocols import KillSwitch, PriceSource, Quote, RiskGate

__all__ = [
    "Broker", "BrokerError", "BrokerOrderNotFound", "TransientBrokerError", "ExecutorConfig",
    "ExecStatus", "ExecutionReport", "OrderExecutor", "KillSwitch", "LogSink", "PaperBroker",
    "PriceSource", "Quote", "RiskGate",
]
