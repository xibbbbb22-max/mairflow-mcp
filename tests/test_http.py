import json
from contextlib import asynccontextmanager

import httpx
import pytest

from mairflow_mcp.__main__ import main
from mairflow_mcp.config import AirflowConfig
from mairflow_mcp.http import BearerTokenMiddleware, build_http_app
from mairflow_mcp.server import create_server

pytestmark = pytest.mark.anyio

DOMAIN = "mai-airflow.in.taou.com"
TOKEN = "s3cret-token"
INITIALIZE = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "t", "version": "1"},
    },
}
MCP_HEADERS = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}


@asynccontextmanager
async def http_client(base_url: str = f"http://{DOMAIN}", **build_kwargs):
    server = create_server(AirflowConfig(base_url="http://airflow.test"))
    app = build_http_app(server, **build_kwargs)
    starlette_app = app.app if isinstance(app, BearerTokenMiddleware) else app
    # httpx's ASGITransport does not run the lifespan that starts the MCP session manager.
    async with starlette_app.router.lifespan_context(starlette_app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=base_url) as client:
            yield client


async def initialize(client: httpx.AsyncClient, token: str | None) -> httpx.Response:
    headers = dict(MCP_HEADERS)
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    return await client.post("/mcp", headers=headers, content=json.dumps(INITIALIZE))


@pytest.mark.parametrize("token", [None, "wrong", ""])
async def test_rejects_missing_or_wrong_token(token) -> None:
    async with http_client(tokens=[TOKEN], host="0.0.0.0") as client:
        response = await initialize(client, token)
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"].startswith("Bearer")


async def test_rejects_non_bearer_scheme() -> None:
    async with http_client(tokens=[TOKEN], host="0.0.0.0") as client:
        response = await client.post(
            "/mcp", headers={**MCP_HEADERS, "Authorization": f"Basic {TOKEN}"}, content=json.dumps(INITIALIZE)
        )
    assert response.status_code == 401


async def test_accepts_any_configured_token_through_a_domain() -> None:
    async with http_client(tokens=["other", TOKEN], host="0.0.0.0") as client:
        response = await initialize(client, TOKEN)
    assert response.status_code == 200, response.text
    assert '"serverInfo"' in response.text
    assert "mairflow-mcp" in response.text


async def test_healthz_and_discovery_need_no_token() -> None:
    async with http_client(tokens=[TOKEN], host="0.0.0.0") as client:
        health = await client.get("/healthz")
        discovery = await client.get("/.well-known/oauth-protected-resource")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert discovery.status_code == 404


async def test_loopback_bind_rejects_domain_unless_allowed() -> None:
    # Behind a reverse proxy on the same machine the server binds to 127.0.0.1, where the SDK only
    # accepts localhost Host headers; --allowed-host adds the public domain.
    async with http_client(tokens=[TOKEN], host="127.0.0.1") as client:
        rejected = await initialize(client, TOKEN)
    async with http_client(tokens=[TOKEN], host="127.0.0.1", allowed_hosts=[DOMAIN]) as client:
        accepted = await initialize(client, TOKEN)
    assert rejected.status_code in (400, 421), rejected.status_code
    assert accepted.status_code == 200, accepted.text


def test_http_transport_requires_a_token(monkeypatch, capsys) -> None:
    monkeypatch.setenv("AIRFLOW_BASE_URL", "http://airflow.test")
    monkeypatch.delenv("MAIRFLOW_MCP_TOKEN", raising=False)
    with pytest.raises(SystemExit) as exit_info:
        main(["--transport", "streamable-http"])
    assert exit_info.value.code == 2
    assert "needs MAIRFLOW_MCP_TOKEN" in capsys.readouterr().err


async def test_stateless_json_by_default() -> None:
    async with http_client(tokens=[TOKEN], host="0.0.0.0") as client:
        init = await initialize(client, TOKEN)
        # No session id to carry over: any later request stands on its own (e.g. after a restart).
        tools = await client.post(
            "/mcp",
            headers={**MCP_HEADERS, "Authorization": f"Bearer {TOKEN}", "MCP-Protocol-Version": "2025-06-18"},
            content=json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
        )
    assert init.headers["content-type"].startswith("application/json")
    assert "mcp-session-id" not in init.headers
    assert tools.status_code == 200, tools.text
    assert "get_dag_run_summary" in {t["name"] for t in tools.json()["result"]["tools"]}


async def test_stateful_mode_keeps_sessions() -> None:
    async with http_client(tokens=[TOKEN], host="0.0.0.0", stateless=False) as client:
        init = await initialize(client, TOKEN)
    assert init.status_code == 200
    assert init.headers["content-type"].startswith("text/event-stream")
    assert init.headers["mcp-session-id"]
