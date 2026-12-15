from __future__ import annotations

import json
from collections.abc import Callable
from datetime import timezone
from typing import Any

import httpx
import pytest

from mairflow_mcp.client import AirflowClient
from mairflow_mcp.config import AirflowConfig
from mairflow_mcp.formatting import set_display_timezone

Handler = Callable[[httpx.Request], httpx.Response]


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture(autouse=True)
def utc_display():
    """create_server sets a process-wide display zone; keep tests independent of each other."""
    set_display_timezone(timezone.utc)
    yield
    set_display_timezone(timezone.utc)


class FakeAirflow:
    """Minimal stand-in for the Airflow API server, routed by (method, raw path)."""

    def __init__(self) -> None:
        self.routes: dict[tuple[str, str], Handler] = {}
        self.requests: list[httpx.Request] = []
        self.issued_tokens = 0
        self.valid_tokens: set[str] = set()
        self.routes[("POST", "/auth/token")] = self._login

    def _login(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        if body != {"username": "admin", "password": "secret"}:
            return httpx.Response(401, json={"detail": "Invalid credentials"})
        self.issued_tokens += 1
        token = f"token-{self.issued_tokens}"
        self.valid_tokens.add(token)
        return httpx.Response(201, json={"access_token": token})

    def expire_tokens(self) -> None:
        self.valid_tokens.clear()

    def add(self, method: str, path: str, payload: Any = None, status: int = 200) -> None:
        self.routes[(method, path)] = lambda _request: httpx.Response(status, json=payload)

    def add_collection(self, path: str, key: str, items: list[Any], page_cap: int = 100) -> None:
        """GET route honouring limit/offset and capping pages like [api] maximum_page_limit."""

        def handler(request: httpx.Request) -> httpx.Response:
            limit = min(int(request.url.params.get("limit", 50)), page_cap)
            offset = int(request.url.params.get("offset", 0))
            return httpx.Response(
                200, json={key: items[offset : offset + limit], "total_entries": len(items)}
            )

        self.routes[("GET", path)] = handler

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.raw_path.decode().split("?", 1)[0]
        route = self.routes.get((request.method, path))
        if path != "/auth/token":
            auth = request.headers.get("Authorization", "")
            if auth.removeprefix("Bearer ") not in self.valid_tokens:
                return httpx.Response(401, json={"detail": "Not authenticated"})
        if route is None:
            return httpx.Response(404, json={"detail": f"No route for {request.method} {path}"})
        return route(request)

    def api_requests(self) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path != "/auth/token"]


@pytest.fixture
def fake_airflow() -> FakeAirflow:
    return FakeAirflow()


def make_config(**overrides: Any) -> AirflowConfig:
    values: dict[str, Any] = {
        "base_url": "http://airflow.test",
        "username": "admin",
        "password": "secret",
        "timezone": "UTC",
    }
    values.update(overrides)
    return AirflowConfig(**values)


@pytest.fixture
def make_client(fake_airflow: FakeAirflow):
    clients: list[AirflowClient] = []

    def factory(**overrides: Any) -> AirflowClient:
        client = AirflowClient(make_config(**overrides), transport=httpx.MockTransport(fake_airflow.handler))
        clients.append(client)
        return client

    return factory
