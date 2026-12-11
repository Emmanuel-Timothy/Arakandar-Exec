# Arakandar-Exec
Current State: ARAKANDAR Exec 1: Fluyt

## Executor (`fluyt/execution`)

The only code path that places orders.

```python
from fluyt.config import load_config
from fluyt.execution import LogSink, OrderExecutor, PaperBroker
from fluyt.risk import KillSwitch, RiskGate

app = load_config()                                   # config/fluyt.yaml, paper by default
kill = KillSwitch(app.risk.kill_switch_file)
gate = RiskGate(app.risk, kill)
sink = LogSink(app.executor.log_path); sink.start()   # JSONL, written off the trading path
ex = OrderExecutor.from_config(app, gate, PaperBroker(prices), prices, kill, sink)
asyncio.create_task(ex.run())                         # exactly one consumer
report = await ex.submit(order)                       # FILLED / REJECTED / FAILED / UNKNOWN
```

Per order, in one task, strictly one at a time: kill switch, duplicate id, mark price present and
fresh, `RiskGate.check`, broker submit (timeout + retry with backoff only on errors that prove the
order was not accepted), then `on_fill` / `on_reject_or_cancel`. A timeout or unexpected error is
never resubmitted: the executor asks the broker for the order by `client_order_id`, and if it still
can't tell, it trips the kill switch. Kill switch trips (flag, other thread, or sentinel file) cancel
open broker orders; daily-loss halts flatten if `risk.flatten_on_daily_loss` is set.

Tests: `python -m pytest`.
