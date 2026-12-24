"""In-memory stand-in for the Windows-only `MetaTrader5` module (netting account)."""
from __future__ import annotations

import threading
import time
from collections.abc import Callable
from itertools import count
from types import SimpleNamespace as NS
from typing import Any

LOGIN, PASSWORD, SERVER = 5_123_456, "pw-secret-123", "Demo-Broker-MT5"
ENV = {"MT5_DEMO_LOGIN": str(LOGIN), "MT5_DEMO_PASSWORD": PASSWORD, "MT5_DEMO_SERVER": SERVER}


def sym(name: str, profit: str, contract: float = 100_000, vmin: float = 0.01, step: float = 0.01,
        point: float = 0.00001, filling: int = 1, exemode: int = 2) -> NS:
    return NS(name=name, currency_profit=profit, trade_contract_size=contract, volume_min=vmin,
              volume_max=100.0, volume_step=step, point=point, filling_mode=filling,
              trade_exemode=exemode, trade_mode=4)


class FakeMt5:
    def __init__(self) -> None:
        self.account = NS(login=LOGIN, server=SERVER, trade_mode=0, currency="USD", margin_mode=0,
                          trade_allowed=True, trade_expert=True, equity=10_000.0, margin=0.0,
                          margin_level=0.0, margin_so_mode=0, margin_so_so=50.0)
        self.terminal = NS(connected=True, trade_allowed=True)
        self.symbols: dict[str, NS] = {
            "EURUSD": sym("EURUSD", "USD"),
            "USDJPY": sym("USDJPY", "JPY", point=0.001),
            "XAUUSD": sym("XAUUSD", "USD", contract=100, point=0.01, filling=2),
            "GBPUSD": sym("GBPUSD", "USD"),
            "EURGBP": sym("EURGBP", "GBP"),
            "XTIUSD": sym("XTIUSD", "USD", contract=1000, point=0.001),
            "US500": sym("US500", "USD", contract=1, vmin=0.1, step=0.1, point=0.01),
        }
        self.ticks: dict[str, NS] = {
            "EURUSD": NS(bid=1.1, ask=1.1001, time_msc=1),
            "USDJPY": NS(bid=150.0, ask=150.02, time_msc=1),
            "XAUUSD": NS(bid=2000.0, ask=2000.5, time_msc=1),
            "GBPUSD": NS(bid=1.3, ask=1.3001, time_msc=1),
            "EURGBP": NS(bid=0.8461, ask=0.8463, time_msc=1),
            "XTIUSD": NS(bid=70.0, ask=70.03, time_msc=1),
            "US500": NS(bid=6000.0, ask=6000.5, time_msc=1),
        }
        self.deals: list[NS] = []
        self.hist_orders: list[NS] = []
        self.orders: list[NS] = []
        self.net: dict[str, float] = {}  # symbol -> signed lots
        self.requests: list[dict[str, Any]] = []
        self.initialized = 0
        self.init_ok = True
        self.err = (1, "Success")
        self.send_hook: Callable[[dict[str, Any]], Any] | None = None
        self.send_delay = 0.0
        self.commission = -0.7
        self.fill_price: float | None = None
        self.threads: set[str] = set()
        self._tickets = count(1000)

    # connection
    def initialize(self, **kw: Any) -> bool:
        self.threads.add(threading.current_thread().name)
        self.init_kw = kw
        self.initialized += 1
        return self.init_ok

    def shutdown(self) -> None:
        pass

    def last_error(self) -> tuple[int, str]:
        return self.err

    def account_info(self) -> NS:
        return self.account

    def terminal_info(self) -> NS:
        return self.terminal

    # symbols / prices
    def symbol_select(self, name: str, enable: bool) -> bool:
        return name in self.symbols

    def symbol_info(self, name: str) -> NS | None:
        return self.symbols.get(name)

    def symbol_info_tick(self, name: str) -> NS | None:
        self.threads.add(threading.current_thread().name)
        return self.ticks.get(name)

    # trading
    def order_send(self, req: dict[str, Any]) -> Any:
        self.requests.append(dict(req))
        if self.send_delay:
            time.sleep(self.send_delay)
        if self.send_hook is not None:
            return self.send_hook(req)
        return self.execute(req)

    def execute(self, req: dict[str, Any], retcode: int = 10009) -> NS:
        if req["action"] == 8:
            self.orders = [o for o in self.orders if o.ticket != req["order"]]
            return NS(retcode=10009, deal=0, order=req["order"], volume=0, price=0, comment="")
        oid, did = next(self._tickets), next(self._tickets)
        price = self.fill_price if self.fill_price is not None else req["price"]
        self.deals.append(NS(ticket=did, order=oid, type=req["type"], volume=req["volume"], price=price,
                             commission=self.commission, fee=0.0, magic=req["magic"],
                             comment=req["comment"], symbol=req["symbol"], time_msc=0))
        self.hist_orders.append(NS(ticket=oid, state=4, magic=req["magic"], comment=req["comment"]))
        sign = 1 if req["type"] == 0 else -1
        self.net[req["symbol"]] = round(self.net.get(req["symbol"], 0.0) + sign * req["volume"], 8)
        return NS(retcode=retcode, deal=did, order=oid, volume=req["volume"], price=price, comment="done")

    def result(self, retcode: int, comment: str = "") -> NS:
        return NS(retcode=retcode, deal=0, order=0, volume=0, price=0, comment=comment)

    # history / state
    def history_deals_get(self, frm: Any, to: Any) -> list[NS]:
        return list(self.deals)

    def history_orders_get(self, frm: Any, to: Any) -> list[NS]:
        return list(self.hist_orders)

    def orders_get(self) -> list[NS]:
        return list(self.orders)

    def positions_get(self) -> list[NS]:
        return [NS(symbol=s, type=0 if v > 0 else 1, volume=abs(v), magic=0)
                for s, v in self.net.items() if v]
