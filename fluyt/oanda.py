"""OANDA v20 environments and credentials, shared by the price feed, the broker adapter and the
backtest candle downloader.

Practice (fxpractice) unless the config is live (mode: live + live_confirmed: true). A token only
works on its own environment, so practice and live use different env var names: a live token is
never sent to practice and vice versa. Tokens and account ids come ONLY from env, never config,
and are never logged.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

PRACTICE_API = "https://api-fxpractice.oanda.com"
PRACTICE_STREAM = "https://stream-fxpractice.oanda.com"
LIVE_API = "https://api-fxtrade.oanda.com"
LIVE_STREAM = "https://stream-fxtrade.oanda.com"
ENV_PRACTICE = ("OANDA_PRACTICE_API_TOKEN", "OANDA_PRACTICE_ACCOUNT_ID")
ENV_LIVE = ("OANDA_API_TOKEN", "OANDA_ACCOUNT_ID")


class Secret:
    __slots__ = ("_v",)

    def __init__(self, v: str) -> None:
        if not v:
            raise ValueError("empty secret")
        self._v = v

    def get(self) -> str:
        return self._v

    def __repr__(self) -> str:
        return "<secret>"

    __str__ = __repr__


@dataclass(frozen=True, slots=True)
class OandaCredentials:
    live: bool
    token: Secret
    account_id: str

    @property
    def api_url(self) -> str:
        return LIVE_API if self.live else PRACTICE_API

    @property
    def stream_url(self) -> str:
        return LIVE_STREAM if self.live else PRACTICE_STREAM

    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token.get()}", "Accept-Datetime-Format": "UNIX",
                "Content-Type": "application/json"}

    def __repr__(self) -> str:
        return f"OandaCredentials(live={self.live}, account=<{len(self.account_id)} chars>)"


def env_names(live: bool) -> tuple[str, str]:
    return ENV_LIVE if live else ENV_PRACTICE


def credentials(env: Mapping[str, str], *, live: bool) -> OandaCredentials:
    """RuntimeError (names only, never values) if the variables for this environment are missing."""
    tn, an = env_names(live)
    token, acct = env.get(tn, "").strip(), env.get(an, "").strip()
    if not token or not acct:
        raise RuntimeError(f"{tn} and {an} must be set")
    if not all(c.isalnum() or c in "-_" for c in acct):
        raise RuntimeError(f"{an} has unexpected characters")
    return OandaCredentials(live, Secret(token), acct)
