"""Suite-wide: no test may reach the real news calendar host."""
from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _no_news_network(monkeypatch: pytest.MonkeyPatch) -> None:
    async def offline(url: str, timeout: float) -> bytes:
        raise OSError("network disabled in tests")
    monkeypatch.setattr("fluyt.news.feed.http_get", offline)
