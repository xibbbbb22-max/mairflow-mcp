"""Running the server as a shared Streamable HTTP service.

Adds what a deployment behind a domain needs on top of the SDK's HTTP app:

- bearer-token authentication for every MCP request (``MAIRFLOW_MCP_TOKEN``);
- Host-header allow-list, so a reverse proxy can forward requests for a domain;
- an unauthenticated ``/healthz`` endpoint for load balancers;
- stateless mode by default: every POST gets a plain JSON response and no session is kept, so
  gateways that buffer or cut long-lived streams do no harm, and restarting the server does not
  break connected clients. None of the tools needs server-to-client streaming.
"""

from __future__ import annotations

import hmac
from collections.abc import Sequence

from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from . import __version__

HEALTH_PATH = "/healthz"
_LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "[::1]")


class BearerTokenMiddleware:
    """Reject HTTP requests without a valid ``Authorization: Bearer <token>`` header.

    Pure ASGI (not BaseHTTPMiddleware) so streamed MCP responses are not buffered.
    """

    def __init__(self, app: ASGIApp, tokens: Sequence[str]) -> None:
        if not tokens:
            raise ValueError("at least one token is required")
        self.app = app
        self._tokens = [t.encode() for t in tokens]

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and not self._is_public(scope["path"]) and not self._authorized(scope):
            response = JSONResponse(
                {"error": "unauthorized", "detail": "missing or invalid bearer token"},
                status_code=401,
                headers={"WWW-Authenticate": 'Bearer realm="mairflow-mcp"'},
            )
            await response(scope, receive, send)
            return
        await self.app(scope, receive, send)

    @staticmethod
    def _is_public(path: str) -> bool:
        # OAuth discovery probes get a plain 404 from the app instead of a 401.
        return path == HEALTH_PATH or path.startswith("/.well-known/")

    def _authorized(self, scope: Scope) -> bool:
        for name, value in scope.get("headers", []):
            if name == b"authorization":
                scheme, _, token = value.partition(b" ")
                if scheme.lower() != b"bearer":
                    return False
                token = token.strip()
                # Compare against every token so timing does not reveal which one matched.
                return any([hmac.compare_digest(token, t) for t in self._tokens])
        return False


def transport_security(allowed_hosts: Sequence[str]) -> TransportSecuritySettings | None:
    """Host/Origin allow-list for the given domains (plus loopback), or None for the SDK default.

    The SDK default only accepts ``localhost`` Host headers when bound to a loopback address and
    checks nothing otherwise, so a reverse proxy in front of a loopback-bound server needs this.
    """
    if not allowed_hosts:
        return None
    hosts: list[str] = []
    origins: list[str] = []
    for host in [*allowed_hosts, *_LOOPBACK_HOSTS]:
        hosts += [host, f"{host}:*"]
        for scheme in ("http", "https"):
            origins += [f"{scheme}://{host}", f"{scheme}://{host}:*"]
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True, allowed_hosts=hosts, allowed_origins=origins
    )


def build_http_app(
    server: MCPServer,
    *,
    tokens: Sequence[str],
    host: str = "127.0.0.1",
    allowed_hosts: Sequence[str] = (),
    path: str = "/mcp",
    stateless: bool = True,
) -> ASGIApp:
    """The Starlette app serving MCP at ``path``, wrapped with token auth when tokens are given.

    ``stateless=False`` keeps MCP sessions and answers with SSE streams (the SDK default).
    """

    @server.custom_route(HEALTH_PATH, methods=["GET"])
    async def healthz(_request: Request) -> JSONResponse:
        return JSONResponse({"status": "ok", "version": __version__})

    app = server.streamable_http_app(
        streamable_http_path=path,
        host=host,
        transport_security=transport_security(allowed_hosts),
        stateless_http=stateless,
        json_response=stateless,
    )
    if tokens:
        return BearerTokenMiddleware(app, tokens)
    return app


def run_http(
    server: MCPServer,
    *,
    tokens: Sequence[str],
    host: str,
    port: int,
    allowed_hosts: Sequence[str] = (),
    stateless: bool = True,
) -> None:
    import uvicorn

    app = build_http_app(server, tokens=tokens, host=host, allowed_hosts=allowed_hosts, stateless=stateless)
    uvicorn.run(app, host=host, port=port, log_level="info")
