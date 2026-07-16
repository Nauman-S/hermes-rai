"""Lightweight fakes emulating the slice of ``aiohttp`` the adapter uses."""

from collections import deque
from typing import Any, Callable, Dict, List, Optional


class FakeResponse:
    """Async-context-manager response, like ``aiohttp``'s."""

    def __init__(
        self,
        status: int = 200,
        json_data: Any = None,
        headers: Optional[Dict[str, str]] = None,
    ):
        self.status = status
        self._json_data = json_data
        self.headers = headers or {}
        self.json_calls = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self):
        self.json_calls += 1
        return self._json_data


class FakeSession:
    """Records ``get``/``post`` calls and replays queued responses/errors."""

    def __init__(
        self,
        get_results: Optional[List[Any]] = None,
        post_result: Any = None,
        on_get_exhausted: Optional[Callable[[], None]] = None,
    ):
        self._get_results = deque(get_results or [])
        self._post_result = post_result
        self._on_get_exhausted = on_get_exhausted
        self.get_calls: List[Dict[str, Any]] = []
        self.post_calls: List[Dict[str, Any]] = []
        self.closed = False

    def get(self, url, headers=None):
        self.get_calls.append({"url": url, "headers": headers})
        result = self._get_results.popleft()
        if not self._get_results and self._on_get_exhausted:
            self._on_get_exhausted()
        if isinstance(result, Exception):
            raise result
        return result

    def post(self, url, headers=None, json=None):
        self.post_calls.append({"url": url, "headers": headers, "json": json})
        result = self._post_result
        if isinstance(result, Exception):
            raise result
        return result

    async def close(self):
        self.closed = True
