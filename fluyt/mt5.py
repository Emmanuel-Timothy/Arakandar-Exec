"""MetaTrader 5 terminal session, shared by the MT5 price feed and the MT5 broker adapter.

The official `MetaTrader5` package (Windows only) talks over IPC to a running MT5 terminal, keeps
ONE connection per process in module-global state and blocks. So:
- every call runs on ONE dedicated worker thread (never on the event loop, never two at once);
- each call has a deadline (asyncio.wait_for); a call that is still queued when its deadline has
  passed is skipped inside the thread (`deadline` argument), so a late order can never go out;
- the terminal is (re)connected lazily inside the thread: initialize + login, then the account is
  checked BEFORE anything else runs: login and server must be the configured ones, and the account
  must be a DEMO account unless the config is live (and a REAL account when it is). Otherwise the
  session refuses to work (Mt5AccountError, not retried).

Credentials come ONLY from env, never config, and are never logged:
  paper: MT5_DEMO_LOGIN, MT5_DEMO_PASSWORD, MT5_DEMO_SERVER
  live:  MT5_LOGIN, MT5_PASSWORD, MT5_SERVER
  both:  MT5_TERMINAL_PATH (optional: terminal64.exe to start/attach to)
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import importlib
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, TypeVar

from fluyt.oanda import Secret

T = TypeVar("T")

ENV_DEMO = ("MT5_DEMO_LOGIN", "MT5_DEMO_PASSWORD", "MT5_DEMO_SERVER")
ENV_LIVE = ("MT5_LOGIN", "MT5_PASSWORD", "MT5_SERVER")
ENV_PATH = "MT5_TERMINAL_PATH"

# ENUM_ACCOUNT_TRADE_MODE / ENUM_ACCOUNT_MARGIN_MODE
ACCOUNT_DEMO, ACCOUNT_CONTEST, ACCOUNT_REAL = 0, 1, 2
MARGIN_NETTING, MARGIN_EXCHANGE, MARGIN_HEDGING = 0, 1, 2
# last_error() codes of the Python API (IPC layer)
IPC_SEND_FAILED, IPC_RECEIVE_FAILED, IPC_INIT_FAILED, IPC_NO_CONNECTION, IPC_TIMEOUT = (
    -10001, -10002, -10003, -10004, -10005)
NOT_SENT_IPC = frozenset({IPC_SEND_FAILED, IPC_INIT_FAILED, IPC_NO_CONNECTION})
UNKNOWN_IPC = frozenset({IPC_RECEIVE_FAILED, IPC_TIMEOUT})


class Mt5Error(Exception):
    """Base for session errors."""


class Mt5NotConnected(Mt5Error):
    """Terminal not running / not logged in / IPC down. Nothing was sent. Retry later."""


class Mt5AccountError(Mt5Error):
    """Logged-in account is not the configured one, or demo/real does not match the mode. Fatal."""


class Mt5Timeout(Mt5Error):
    """The call did not finish in time. If it was a trade request it MAY have been executed."""


class Mt5Expired(Mt5Error):
    """The call was still queued behind a slow call when its deadline passed: it never ran."""


@dataclass(frozen=True, slots=True)
class Mt5Credentials:
    live: bool
    login: int
    password: Secret
    server: str
    terminal_path: str | None = None

    def __repr__(self) -> str:
        return f"Mt5Credentials(live={self.live}, server={self.server!r}, login=<hidden>)"


def env_names(live: bool) -> tuple[str, ...]:
    return ENV_LIVE if live else ENV_DEMO


def credentials(env: Mapping[str, str], *, live: bool) -> Mt5Credentials:
    """RuntimeError (names only, never values) if this environment's variables are missing."""
    ln, pn, sn = env_names(live)
    login, pw, server = (env.get(n, "").strip() for n in (ln, pn, sn))
    if not login or not pw or not server:
        raise RuntimeError(f"{ln}, {pn} and {sn} must be set")
    if not login.isdigit():
        raise RuntimeError(f"{ln} must be the numeric account number")
    return Mt5Credentials(live, int(login), Secret(pw), server, env.get(ENV_PATH, "").strip() or None)


def load_module() -> Any:
    try:
        return importlib.import_module("MetaTrader5")
    except ImportError:
        raise RuntimeError("the MetaTrader5 package is not installed (Windows only: "
                           "pip install -e .[mt5]) ") from None


def last_error(mod: Any) -> tuple[int, str]:
    try:
        code, msg = mod.last_error()
        return int(code), str(msg)[:200]
    except Exception:  # noqa: BLE001
        return 0, "unknown"


class Mt5Session:
    """One MT5 terminal connection, one worker thread. Use `await run(fn)`: fn(module) runs on the
    worker thread after the connection and account checks. Shared by feed and broker."""

    def __init__(self, creds: Mt5Credentials, *, module: Any = None,
                 connect_timeout_ms: int = 10_000, clock: Callable[[], float] = time.monotonic) -> None:
        self.creds = creds
        self._mod = module
        self._connect_timeout_ms = connect_timeout_ms
        self._clock = clock  # monotonic: deadlines only
        self._pool = concurrent.futures.ThreadPoolExecutor(1, thread_name_prefix="fluyt-mt5")
        self._connected = False
        self._fatal: str | None = None
        self.account: Any = None  # account_info() from the last connect (worker thread writes)

    def __repr__(self) -> str:
        return f"Mt5Session(live={self.creds.live}, server={self.creds.server!r})"

    @property
    def is_live(self) -> bool:
        return self.creds.live

    async def run(self, fn: Callable[[Any], T], timeout: float) -> T:
        """Run fn(module) on the worker thread. Mt5Expired if it had not started when the timeout
        hit (it never will); Mt5Timeout if it started but did not finish (it may still complete);
        Mt5NotConnected / Mt5AccountError from the connection; anything fn raises is re-raised."""
        st = _CallState(self._clock() + timeout)
        fut = asyncio.get_running_loop().run_in_executor(self._pool, self._call, fn, st)
        try:
            return await asyncio.wait_for(asyncio.shield(fut), timeout)
        except TimeoutError:
            fut.add_done_callback(_swallow)
            with st.lock:
                if not st.started:
                    st.cancelled = True
                    raise Mt5Expired(f"MT5 call still queued after {timeout}s; not run") from None
            raise Mt5Timeout(f"MT5 call did not finish in {timeout}s") from None

    def _call(self, fn: Callable[[Any], T], st: _CallState) -> T:
        with st.lock:
            if st.cancelled or self._clock() >= st.deadline:
                st.cancelled = True
                raise Mt5Expired("MT5 call expired in the queue; not run")
            st.started = True
        mod = self._ensure()
        return fn(mod)

    def _ensure(self) -> Any:
        if self._fatal:
            raise Mt5AccountError(self._fatal)
        if self._mod is None:
            self._mod = load_module()
        mod = self._mod
        if self._connected:
            return mod
        c = self.creds
        kw: dict[str, Any] = dict(login=c.login, password=c.password.get(), server=c.server,
                                  timeout=self._connect_timeout_ms)
        if c.terminal_path:
            kw["path"] = c.terminal_path
        if not mod.initialize(**kw):
            code, msg = last_error(mod)
            raise Mt5NotConnected(f"MT5 initialize failed ({code} {msg})")
        acct = mod.account_info()
        try:
            self._check_account(acct)
        except Mt5AccountError as e:
            self._fatal = str(e)
            mod.shutdown()
            raise
        except Exception:
            mod.shutdown()
            raise
        self.account = acct
        self._connected = True
        return mod

    def _check_account(self, a: Any) -> None:
        if a is None:
            raise Mt5NotConnected("MT5 account_info unavailable after login")
        if int(a.login) != self.creds.login or str(a.server) != self.creds.server:
            raise Mt5AccountError("MT5 terminal is logged into another account/server than configured")
        mode = int(a.trade_mode)
        if self.creds.live and mode != ACCOUNT_REAL:
            raise Mt5AccountError("live config, but the MT5 account is not a real account")
        if not self.creds.live and mode != ACCOUNT_DEMO:
            raise Mt5AccountError("paper config needs an MT5 DEMO account (this one is "
                                  f"{'REAL' if mode == ACCOUNT_REAL else 'contest'}); refusing")

    def reset(self) -> None:
        """Forget the connection (after IPC errors): the next call reconnects. Thread-safe enough:
        it only flips a flag the worker reads before its next call."""
        self._connected = False

    async def close(self) -> None:
        def _shutdown(mod: Any) -> None:
            mod.shutdown()
        if self._connected:
            try:
                await self.run(_shutdown, 5.0)
            except Exception:  # noqa: BLE001
                pass
        self._connected = False
        self._pool.shutdown(wait=False, cancel_futures=True)


class _CallState:
    __slots__ = ("cancelled", "deadline", "lock", "started")

    def __init__(self, deadline: float) -> None:
        self.deadline = deadline
        self.lock = threading.Lock()
        self.started = False
        self.cancelled = False


def _swallow(f: asyncio.Future[Any]) -> None:
    if not f.cancelled():
        f.exception()  # mark retrieved: a late result/exception of a timed-out call is ignored
